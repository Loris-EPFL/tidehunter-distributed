"""Small, bounded Compute Engine and Cloud Storage JSON REST clients."""
import base64
import datetime
import hashlib
import http.client
import io
import ipaddress
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

STORAGE_ENDPOINT = 'https://storage.googleapis.com'
# The free launch rehearsal serves the GCE, IAM and Cloud Resource Manager JSON
# surfaces from one plain-HTTP process. Only the rehearsal driver sets this; a
# value outside a loopback or private address is refused so it can never name a
# cloud endpoint.
REHEARSAL_API = 'TIDEHUNTER_REHEARSAL_API'
# IAM Credentials mints delegated tokens of at most one hour. Refresh early so
# a long cell never sends an expired token.
TOKEN_LIFETIME_SECONDS = 3600
TOKEN_REFRESH_MARGIN_SECONDS = 60
# A single multipart POST sends the whole body through one 30 s socket and has
# no retry, so a 950 MB samples.csv failed after its cell had passed (28
# November 2026). Bodies above this threshold use the resumable protocol.
RESUMABLE_THRESHOLD = 32 * 1024 * 1024
# GCS requires each resumable chunk to be a multiple of 256 KiB.
RESUMABLE_CHUNK_SIZE = 32 * 1024 * 1024
# Consecutive transient failures allowed before the upload is declared failed.
RESUMABLE_ATTEMPTS = 5
# Each chunk gets its own socket bound; no request covers the whole object.
RESUMABLE_TIMEOUT_SECONDS = 300
TRANSIENT_STATUS = (408, 429, 500, 502, 503, 504)
# testIamPermissions is a read-only POST. The Resource Manager read quota is
# per minute for the whole project, so its retries span about one minute.
IAM_TEST_RETRY = {'read_only': True, 'read_retries': 7, 'max_backoff': 30}


class ApiError(RuntimeError):
    def __init__(self, status, message):
        self.status = status
        self.message = message
        super().__init__(f'Google API {status}: {message}')


class DeadlineExpired(TimeoutError):
    """A caller-owned deadline expired; the request is not retried."""


class _TransientUploadError(RuntimeError):
    """A resumable request that can be retried without losing committed bytes."""


class _ExistingObject(Exception):
    """The immutable object already exists; the caller decides if it matches."""


class _ExpiredSession(Exception):
    """The resumable session no longer exists; restart it from offset zero."""


# The workstation's login lapses every few hours and is renewed by a person: a
# command refused meanwhile never reached the API and waits this long.
LOGIN_WAIT_SECONDS = 900
LOGIN_RETRY_SECONDS = 20


def login_lapsed(stderr):
    return 'gcloud auth login' in (stderr or '')


def local_token(project):
    give_up = time.monotonic() + LOGIN_WAIT_SECONDS
    while True:
        try:
            # 120 s: a token refresh over a degraded workstation uplink exceeded 30 s (12 November 2026).
            return subprocess.check_output(['gcloud', 'auth', 'print-access-token', '--project=' + project, '--quiet'], text=True, stderr=subprocess.PIPE, timeout=120).strip()
        except subprocess.CalledProcessError as error:
            if not login_lapsed(error.stderr) or time.monotonic() >= give_up:
                sys.stderr.write(error.stderr or '')
                raise
        time.sleep(LOGIN_RETRY_SECONDS)


def metadata_token():
    request = urllib.request.Request('http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token', headers={'Metadata-Flavor': 'Google'})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=10) as response:
        if response.headers.get('Metadata-Flavor') != 'Google':
            raise ValueError('untrusted metadata server')
        return json.load(response)['access_token']


def token_expiry(expire_time, *, now=None):
    """Monotonic instant to refresh by, from an IAM `expireTime`.

    A response without a parsable expiry is treated as the shortest admitted
    lifetime, so the next request mints a new token instead of trusting an
    unknown one.
    """
    now = now or time.monotonic
    fallback = now() + TOKEN_LIFETIME_SECONDS - 2 * TOKEN_REFRESH_MARGIN_SECONDS
    if not isinstance(expire_time, str) or not expire_time:
        return fallback
    try:
        parsed = datetime.datetime.fromisoformat(expire_time.replace('Z', '+00:00'))
    except ValueError:
        return fallback
    remaining = (parsed - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
    if remaining <= 0:
        return now()
    return now() + max(0, remaining - TOKEN_REFRESH_MARGIN_SECONDS)


def mint_delegated_token(api, account):
    """Mint one delegated token now and return (access token, expireTime)."""
    if not isinstance(account, str) or not account:
        raise ValueError('a delegated service account is required')
    base = rehearsal_api()
    url = ((base or 'https://iamcredentials.googleapis.com') + '/v1/projects/-/serviceAccounts/'
           + urllib.parse.quote(account, safe='') + ':generateAccessToken')
    body = json.dumps({'scope': ['https://www.googleapis.com/auth/cloud-platform'],
                       'lifetime': f'{TOKEN_LIFETIME_SECONDS}s'}).encode()
    response = json.loads(api._request('POST', url, body,
                                       {'Content-Type': 'application/json'}))
    token = response.get('accessToken')
    if not isinstance(token, str) or not token:
        raise ValueError('IAM Credentials did not return an access token')
    return token, response.get('expireTime')


def delegated_token(api, account):
    """A provider that mints one delegated token and refreshes it before expiry.

    The workstation cannot read the campaign bucket as its own user, so every
    laptop-side client acts as the bench-guest service account. A token minted
    once and held for the run expires after an hour and a long cell then fails
    with 401; this provider mints again shortly before the recorded expiry.
    """
    if not isinstance(account, str) or not account:
        raise ValueError('a delegated service account is required')
    lock = threading.Lock()
    state = {'token': None, 'refresh_at': 0.0}

    def provider():
        with lock:
            if state['token'] is not None and time.monotonic() < state['refresh_at']:
                return state['token']
            token, expire_time = mint_delegated_token(api, account)
            state['token'] = token
            state['refresh_at'] = token_expiry(expire_time)
            return token

    return provider


def token_remaining_seconds(expire_time):
    """Wall-clock seconds until an IAM expireTime, or None when unparsable."""
    if not isinstance(expire_time, str) or not expire_time:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(expire_time.replace('Z', '+00:00'))
    except ValueError:
        return None
    return (parsed - datetime.datetime.now(datetime.timezone.utc)).total_seconds()


def require_paid_credentials(config, step, *, api=None, now=None):
    """Refuse a paid step unless the user and the bench guest can mint now.

    The workstation incident that motivated this gate was an expired rapt: every
    stop path failed because it needed `gcloud` credentials. A paid step must
    prove both identities with a live mint before it reserves anything. The
    returned receipt records only hashes and the issue instant, never a token.
    """
    if not isinstance(step, str) or not step:
        raise ValueError('a paid step name is required')
    project = config.get('project_id') if isinstance(config, dict) else None
    account = config.get('service_account') if isinstance(config, dict) else None
    if not isinstance(project, str) or not project:
        raise ValueError('a paid step requires project_id')
    if not isinstance(account, str) or not account:
        raise ValueError('a paid step requires service_account')
    issued = time.time() if now is None else now
    if type(issued) not in (int, float) or issued <= 0:
        raise ValueError('invalid credential issue time')
    try:
        user_token = local_token(project)
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError('gcloud auth login is required before a paid step') from exc
    if not isinstance(user_token, str) or not user_token:
        raise ValueError('gcloud auth did not return a user access token')
    client = api or GoogleApi(project, token_provider=lambda: user_token)
    guest_token, expire_time = mint_delegated_token(client, account)
    remaining = token_remaining_seconds(expire_time)
    if remaining is None or remaining <= TOKEN_REFRESH_MARGIN_SECONDS:
        raise ValueError('delegated bench-guest token is not fresh')
    return {'schema_version': 1, 'step': step, 'issued_epoch': issued,
            'issued_utc': datetime.datetime.fromtimestamp(
                issued, datetime.timezone.utc).isoformat().replace('+00:00', 'Z'),
            'user_token_sha256': hashlib.sha256(user_token.encode()).hexdigest(),
            'guest_token_sha256': hashlib.sha256(guest_token.encode()).hexdigest(),
            'guest_expire_time': expire_time,
            'guest_remaining_seconds': int(remaining)}


def record_credential_receipt(path, receipt):
    """Write one gate receipt next to the step's durable output."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(receipt, sort_keys=True, separators=(',', ':')) + '\n')


REHEARSAL_ENDPOINT = 'TIDEHUNTER_REHEARSAL_STORE'


def rehearsal_endpoint():
    """The explicit local store of the free fleet rehearsal, or None.

    The value must be plain HTTP on a loopback or private address, so it can
    never name a cloud endpoint. Only the rehearsal driver sets it.
    """
    value = os.environ.get(REHEARSAL_ENDPOINT)
    if not value:
        return None
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme != 'http' or not parsed.hostname:
        raise ValueError(f'{REHEARSAL_ENDPOINT} must be a plain HTTP endpoint')
    try:
        address = ipaddress.ip_address(parsed.hostname)
    except ValueError:
        if parsed.hostname != 'localhost':
            raise ValueError(f'{REHEARSAL_ENDPOINT} must name a loopback or private address')
    else:
        if not (address.is_loopback or address.is_private):
            raise ValueError(f'{REHEARSAL_ENDPOINT} must name a loopback or private address')
    return value.rstrip('/')


def rehearsal_api():
    """The explicit local control-plane of the free launch rehearsal, or None.

    The rehearsal uses one HTTP process for the GCE, IAM and Cloud Resource
    Manager surfaces the launch chain reads. It must be plain HTTP on a
    loopback or private address, so it can never name a cloud endpoint.
    """
    value = os.environ.get(REHEARSAL_API)
    if not value:
        return None
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme != 'http' or not parsed.hostname or parsed.query or parsed.fragment:
        raise ValueError(f'{REHEARSAL_API} must be a plain HTTP endpoint')
    try:
        address = ipaddress.ip_address(parsed.hostname)
    except ValueError:
        if parsed.hostname != 'localhost':
            raise ValueError(f'{REHEARSAL_API} must name a loopback or private address')
    else:
        if not (address.is_loopback or address.is_private):
            raise ValueError(f'{REHEARSAL_API} must name a loopback or private address')
    return value.rstrip('/')


def campaign_client(config, *, guest=False):
    """The one campaign credential path.

    A guest uses its own metadata identity. The workstation delegates to the
    campaign service account with a refreshing token. A local rehearsal names
    an explicit store endpoint and uses its own token; it has no cloud identity.
    """
    endpoint = config.get('store_endpoint') or rehearsal_endpoint()
    if endpoint is not None:
        return GoogleApi(config['project_id'], token_provider=lambda: 'rehearsal',
                         endpoint=endpoint)
    if guest:
        return GoogleApi(config['project_id'], token_provider=metadata_token)
    account = config.get('service_account')
    return GoogleApi(config['project_id']).impersonated(account)


class GoogleApi:
    def __init__(self, project, *, token_provider=None, opener=None, endpoint=None):
        if not project:
            raise ValueError('project_id is required')
        self.project = project
        self.endpoint = (endpoint or rehearsal_endpoint() or STORAGE_ENDPOINT).rstrip('/')
        if token_provider is None:
            token_provider = ((lambda: 'rehearsal') if self.endpoint != STORAGE_ENDPOINT
                              else (lambda: local_token(project)))
        self.token_provider = token_provider
        self.opener = opener or urllib.request.urlopen

    def _request(self, method, url, body=None, headers=None, read_retries=3, read_only=False, max_backoff=4):
        """A GET, or a POST the caller marks read_only, retries transient errors."""
        headers = dict(headers or {})
        attempts = read_retries if method == 'GET' or read_only else 1
        for n in range(attempts):
            try:
                # Inside the retry: on a saturated guest the metadata-server
                # token fetch times out like any other transient request.
                headers['Authorization'] = 'Bearer ' + self.token_provider()
                req = urllib.request.Request(url, data=body, headers=headers, method=method)
                with self.opener(req, timeout=30) as response:
                    return response.read()
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode('utf-8', 'replace')
                if exc.code not in (429, 500, 502, 503, 504) or n + 1 == attempts:
                    raise ApiError(exc.code, detail) from exc
            # A local deadline is not a transient network failure: the token
            # provider raises it, and retrying only delays the caller's stop.
            except DeadlineExpired:
                raise
            # urlopen wraps only connect/send errors as URLError; a peer close
            # while waiting for the response surfaces as a raw ConnectionError.
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                if n + 1 == attempts:
                    raise ApiError(None, str(exc)) from exc
            time.sleep(min(2 ** n, max_backoff))
        raise AssertionError('unreachable')

    def request(self, method, path, body=None, query=None):
        version = 'beta' if path.startswith('beta/') else 'v1'
        path = path.removeprefix('beta/')
        base = rehearsal_api()
        root = (base + '/compute' if base else 'https://compute.googleapis.com/compute')
        url = root + '/' + version + '/projects/' + urllib.parse.quote(self.project, safe='') + '/' + path.lstrip('/')
        if query:
            url += '?' + urllib.parse.urlencode(query)
        encoded = json.dumps(body).encode() if body is not None else None
        raw = self._request(method, url, encoded, {'Content-Type': 'application/json'} if encoded else None)
        return json.loads(raw) if raw else {}

    def project_permissions(self, permissions):
        base = rehearsal_api()
        url = ((base or 'https://cloudresourcemanager.googleapis.com') + '/v1/projects/'
               + urllib.parse.quote(self.project, safe='') + ':testIamPermissions')
        body = json.dumps({'permissions': list(permissions)}).encode()
        return json.loads(self._request('POST', url, body, {'Content-Type': 'application/json'},
                                        **IAM_TEST_RETRY)).get('permissions', [])

    def service_account_permissions(self, account, permissions):
        base = rehearsal_api()
        url = ((base or 'https://iam.googleapis.com') + '/v1/projects/-/serviceAccounts/'
               + urllib.parse.quote(account, safe='') + ':testIamPermissions')
        body = json.dumps({'permissions': list(permissions)}).encode()
        return json.loads(self._request('POST', url, body, {'Content-Type': 'application/json'},
                                        **IAM_TEST_RETRY)).get('permissions', [])

    def impersonated(self, account):
        """A client that acts as `account` with a token refreshed before expiry."""
        return GoogleApi(self.project, token_provider=delegated_token(self, account),
                         opener=self.opener, endpoint=self.endpoint)

    def bucket_permissions(self, bucket, permissions):
        base = rehearsal_api()
        url = ((base or STORAGE_ENDPOINT) + '/storage/v1/b/' + urllib.parse.quote(bucket, safe='')
               + '/iam/testPermissions?')
        url += urllib.parse.urlencode([('permissions', p) for p in permissions])
        return json.loads(self._request('GET', url)).get('permissions', [])

    def objects(self, bucket):
        return ObjectStore(self, bucket)


class ObjectStore:
    def __init__(self, api, bucket):
        if not bucket:
            raise ValueError('bucket is required')
        self.api, self.bucket = api, bucket
        self.base = api.endpoint + '/storage/v1/b/' + urllib.parse.quote(bucket, safe='') + '/o'

    def _url(self, key, query=None):
        url = self.base + '/' + urllib.parse.quote(key, safe='')
        if query:
            url += '?' + urllib.parse.urlencode(query)
        return url

    def put(self, key, data, *, content_type='application/octet-stream', if_generation_match=None, metadata=None):
        digest = hashlib.sha256(data).hexdigest()
        attrs = dict(metadata or {})
        attrs['sha256'] = digest
        if len(data) > RESUMABLE_THRESHOLD:
            return self._resumable(
                key, len(data), lambda offset, length: data[offset:offset + length],
                content_type=content_type, if_generation_match=if_generation_match,
                metadata=attrs, sha256=digest,
                md5_base64=base64.b64encode(hashlib.md5(data).digest()).decode('ascii'))
        boundary = 'gcp-' + uuid.uuid4().hex
        description = json.dumps({'name': key, 'metadata': attrs}).encode()
        body = (b'--' + boundary.encode() + b'\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n' + description + b'\r\n--' + boundary.encode() + b'\r\nContent-Type: ' + content_type.encode() + b'\r\n\r\n' + data + b'\r\n--' + boundary.encode() + b'--\r\n')
        query = {'uploadType': 'multipart'}
        if if_generation_match is not None:
            query['ifGenerationMatch'] = str(if_generation_match)
        url = (self.api.endpoint + '/upload/storage/v1/b/'
               + urllib.parse.quote(self.bucket, safe='') + '/o?'
               + urllib.parse.urlencode(query))
        result = json.loads(self.api._request('POST', url, body, {'Content-Type': 'multipart/related; boundary=' + boundary}))
        if result.get('metadata', {}).get('sha256') != digest or int(result.get('size', -1)) != len(data) or not result.get('generation'):
            raise ValueError('GCS upload receipt mismatch')
        return result

    def head(self, key):
        return json.loads(self.api._request('GET', self._url(key)))

    def delete(self, key, *, if_generation_match):
        return self.api._request('DELETE', self._url(key, {'ifGenerationMatch': str(if_generation_match)}))

    def copy(self, source, destination, *, if_generation_match=None):
        """Copy one object server-side; the destination keeps the metadata.

        `if_generation_match` applies to the destination, so a copy never
        replaces an object another writer published.
        """
        url = (self.base + '/' + urllib.parse.quote(source, safe='') + '/copyTo/b/'
               + urllib.parse.quote(self.bucket, safe='') + '/o/'
               + urllib.parse.quote(destination, safe=''))
        if if_generation_match is not None:
            url += '?' + urllib.parse.urlencode({'ifGenerationMatch': str(if_generation_match)})
        result = json.loads(self.api._request('POST', url, b'', {'Content-Type': 'application/json'}))
        if result.get('name') != destination or not result.get('generation'):
            raise ValueError('GCS copy receipt mismatch')
        return result

    def get(self, key, *, generation=None, max_bytes=256 * 1024 * 1024):
        meta = self.head(key) if generation is None else json.loads(self.api._request('GET', self._url(key, {'generation': generation})))
        if int(meta['size']) > max_bytes:
            raise ValueError('GCS object exceeds max_bytes')
        generation = str(meta['generation'])
        data = self.api._request('GET', self._url(key, {'alt': 'media', 'generation': generation}))
        if len(data) != int(meta['size']) or (meta.get('metadata', {}).get('sha256') and hashlib.sha256(data).hexdigest() != meta['metadata']['sha256']):
            raise ValueError('GCS object integrity mismatch')
        return data

    def upload(self, key, path, *, content_type='application/octet-stream', if_generation_match=None, metadata=None, deadline_check=None):
        path = Path(path)
        stat = path.stat()
        size = stat.st_size
        large = size > RESUMABLE_THRESHOLD
        digest = hashlib.sha256()
        md5 = hashlib.md5() if large else None
        with path.open('rb') as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b''):
                if deadline_check:
                    deadline_check()
                digest.update(chunk)
                if md5 is not None:
                    md5.update(chunk)
        attrs = dict(metadata or {})
        attrs['sha256'] = digest.hexdigest()
        if large:
            with path.open('rb') as source:
                def read(offset, length):
                    source.seek(offset)
                    return source.read(length)
                result = self._resumable(
                    key, size, read, content_type=content_type,
                    if_generation_match=if_generation_match, metadata=attrs,
                    sha256=attrs['sha256'],
                    md5_base64=base64.b64encode(md5.digest()).decode('ascii'),
                    deadline_check=deadline_check)
            after = path.stat()
            if after.st_size != size or after.st_mtime_ns != stat.st_mtime_ns:
                raise ValueError('file changed during upload')
            return result
        boundary = 'gcp-' + uuid.uuid4().hex
        prefix = (b'--' + boundary.encode() + b'\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n' +
                  json.dumps({'name': key, 'metadata': attrs}).encode() +
                  b'\r\n--' + boundary.encode() + b'\r\nContent-Type: ' + content_type.encode() + b'\r\n\r\n')
        suffix = b'\r\n--' + boundary.encode() + b'--\r\n'
        def chunks():
            sent = 0
            actual = hashlib.sha256()
            yield prefix
            with path.open('rb') as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b''):
                    if deadline_check:
                        deadline_check()
                    sent += len(chunk)
                    if sent > size:
                        raise ValueError('file changed during upload')
                    actual.update(chunk)
                    yield chunk
            if sent != size or actual.hexdigest() != attrs['sha256']:
                raise ValueError('file changed during upload')
            yield suffix
        query = {'uploadType': 'multipart'}
        if if_generation_match is not None:
            query['ifGenerationMatch'] = str(if_generation_match)
        url = (self.api.endpoint + '/upload/storage/v1/b/'
               + urllib.parse.quote(self.bucket, safe='') + '/o?'
               + urllib.parse.urlencode(query))
        headers = {'Authorization': 'Bearer ' + self.api.token_provider(),
                   'Content-Type': 'multipart/related; boundary=' + boundary,
                   'Content-Length': str(len(prefix) + size + len(suffix))}
        if deadline_check:
            deadline_check()
        request = urllib.request.Request(url, data=chunks(), headers=headers, method='POST')
        try:
            with self.api.opener(request, timeout=300) as response:
                result = json.load(response)
        except urllib.error.HTTPError as exc:
            raise ApiError(exc.code, exc.read().decode('utf-8', 'replace')) from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            raise ApiError(None, str(exc)) from exc
        if result.get('metadata', {}).get('sha256') != attrs['sha256'] or int(result.get('size', -1)) != size or not result.get('generation'):
            raise ValueError('GCS upload receipt mismatch')
        return result

    def _resumable(self, key, size, read, *, content_type, if_generation_match,
                   metadata, sha256, md5_base64, deadline_check=None):
        """Upload one body in resumable chunks, resuming from the server offset.

        Each chunk and each status query is its own bounded request. A lost
        response is repaired by asking the session what it kept, never by
        resending the whole object. Under `ifGenerationMatch=0` an object that
        another attempt already published is accepted only when its bytes
        match, which makes a retry after a lost final response a success.
        """
        session = self._open_session(
            key, size, content_type=content_type,
            if_generation_match=if_generation_match, metadata=metadata,
            deadline_check=deadline_check)
        if session is None:
            return self._existing_object(key, size, sha256, md5_base64)
        offset = 0
        stalled = 0
        restarted = False
        query = False
        while True:
            if offset < size and not query:
                if deadline_check:
                    deadline_check()
                length = min(RESUMABLE_CHUNK_SIZE, size - offset)
                chunk = read(offset, length)
                if len(chunk) != length:
                    raise ValueError('file changed during upload')
                try:
                    status, headers, payload = self._resumable_request(
                        'PUT', session, io.BytesIO(chunk),
                        {'Content-Type': content_type,
                         'Content-Length': str(len(chunk)),
                         'Content-Range': f'bytes {offset}-{offset + length - 1}/{size}'},
                        deadline_check)
                except _TransientUploadError:
                    query = True
                else:
                    if status in (200, 201):
                        return self._resumable_receipt(payload, size, sha256)
                    if status == 308:
                        next_offset = self._range_offset(headers.get('range'), size)
                        if next_offset > offset:
                            stalled = 0
                        else:
                            stalled = self._stall(stalled)
                        offset = next_offset
                        continue
                    if status in (409, 412) and if_generation_match in (0, '0'):
                        return self._existing_object(key, size, sha256, md5_base64)
                    if status is not None and status not in TRANSIENT_STATUS:
                        raise ApiError(status, payload.decode('utf-8', 'replace'))
                    query = True
            # Never resend a chunk whose fate is unknown: ask the session
            # which bytes it kept, then send from that offset.
            previous = offset
            try:
                offset, receipt = self._session_status(session, size, deadline_check)
            except _ExpiredSession as exc:
                if restarted:
                    raise ApiError(exc.args[0], 'resumable session expired') from None
                restarted = True
                session = self._open_session(
                    key, size, content_type=content_type,
                    if_generation_match=if_generation_match, metadata=metadata,
                    deadline_check=deadline_check)
                if session is None:
                    return self._existing_object(key, size, sha256, md5_base64)
                offset = 0
                query = False
                continue
            except _TransientUploadError as exc:
                query = True
                stalled = self._stall(stalled, exc)
                continue
            query = False
            if receipt is not None:
                return self._resumable_receipt(receipt, size, sha256)
            if offset > previous:
                stalled = 0
            else:
                stalled = self._stall(stalled)

    def _open_session(self, key, size, *, content_type, if_generation_match,
                      metadata, deadline_check):
        try:
            return self._start_session(
                key, size, content_type=content_type,
                if_generation_match=if_generation_match, metadata=metadata,
                deadline_check=deadline_check)
        except _ExistingObject:
            return None

    def _stall(self, count, error=None):
        count += 1
        if count > RESUMABLE_ATTEMPTS:
            raise ApiError(None, f'GCS resumable upload made no progress: {error}') from error
        time.sleep(min(2 ** (count - 1), 8))
        return count

    def _start_session(self, key, size, *, content_type, if_generation_match,
                       metadata, deadline_check):
        query = {'uploadType': 'resumable', 'name': key}
        if if_generation_match is not None:
            query['ifGenerationMatch'] = str(if_generation_match)
        url = (self.api.endpoint + '/upload/storage/v1/b/'
               + urllib.parse.quote(self.bucket, safe='') + '/o?'
               + urllib.parse.urlencode(query))
        body = json.dumps({'name': key, 'metadata': metadata}).encode()
        failures = 0
        while True:
            try:
                status, headers, payload = self._resumable_request(
                    'POST', url, io.BytesIO(body),
                    {'Content-Type': 'application/json; charset=UTF-8',
                     'Content-Length': str(len(body)),
                     'X-Upload-Content-Type': content_type,
                     'X-Upload-Content-Length': str(size)},
                    deadline_check)
            except _TransientUploadError as exc:
                failures += 1
                if failures > RESUMABLE_ATTEMPTS:
                    raise ApiError(None, str(exc)) from exc
                time.sleep(min(2 ** (failures - 1), 8))
                continue
            if status in (409, 412) and if_generation_match in (0, '0'):
                raise _ExistingObject()
            if status in (200, 201):
                location = headers.get('location')
                if not location:
                    raise ValueError('GCS resumable session has no location')
                return location
            if status in TRANSIENT_STATUS:
                failures += 1
                if failures > RESUMABLE_ATTEMPTS:
                    raise ApiError(status, payload.decode('utf-8', 'replace'))
                time.sleep(min(2 ** (failures - 1), 8))
                continue
            raise ApiError(status, payload.decode('utf-8', 'replace'))

    def _session_status(self, session, size, deadline_check):
        status, headers, payload = self._resumable_request(
            'PUT', session, io.BytesIO(b''),
            {'Content-Length': '0', 'Content-Range': f'bytes */{size}'},
            deadline_check)
        if status in (200, 201):
            return size, payload
        if status == 308:
            return self._range_offset(headers.get('range'), size), None
        if status in (404, 410):
            raise _ExpiredSession(status)
        if status in TRANSIENT_STATUS:
            raise _TransientUploadError(f'Google API {status}: '
                                        + payload.decode('utf-8', 'replace'))
        raise ApiError(status, payload.decode('utf-8', 'replace'))

    def _resumable_request(self, method, url, data, headers, deadline_check):
        headers = dict(headers)
        headers['Authorization'] = 'Bearer ' + self.api.token_provider()
        if deadline_check:
            deadline_check()
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.api.opener(request, timeout=RESUMABLE_TIMEOUT_SECONDS) as response:
                payload = response.read()
                return (getattr(response, 'status', 200), self._headers(response),
                        payload)
        except urllib.error.HTTPError as exc:
            try:
                payload = exc.read()
            except (http.client.HTTPException, OSError) as read_error:
                raise _TransientUploadError(str(read_error)) from read_error
            finally:
                exc.close()
            return exc.code, self._headers(exc), payload
        except (urllib.error.URLError, http.client.HTTPException,
                TimeoutError, ConnectionError) as exc:
            raise _TransientUploadError(str(exc)) from exc

    @staticmethod
    def _headers(response):
        values = getattr(response, 'headers', None)
        try:
            return {name.lower(): value for name, value in values.items()}
        except AttributeError:
            return {}

    @staticmethod
    def _range_offset(value, size):
        """Bytes the server has committed, from a 308 `Range` header."""
        if not value:
            return 0
        try:
            _, span = value.split('=', 1)
            _, end = span.split('-', 1)
            offset = int(end) + 1
        except (ValueError, AttributeError):
            raise ValueError('GCS resumable response has an invalid Range') from None
        if not 0 <= offset <= size:
            raise ValueError('GCS resumable response has an invalid Range')
        return offset

    @staticmethod
    def _resumable_receipt(payload, size, sha256):
        result = payload if isinstance(payload, dict) else json.loads(payload)
        if (result.get('metadata', {}).get('sha256') != sha256
                or int(result.get('size', -1)) != size
                or not result.get('generation')):
            raise ValueError('GCS upload receipt mismatch')
        return result

    def _existing_object(self, key, size, sha256, md5_base64):
        """Accept the immutable object only when it holds the same bytes."""
        head = self.head(key)
        if int(head.get('size', -1)) != size:
            raise ValueError(f'GCS object exists with different content: {key}')
        stored_sha = (head.get('metadata') or {}).get('sha256')
        stored_md5 = head.get('md5Hash')
        if (stored_sha is not None and stored_sha != sha256
                or stored_md5 is not None and md5_base64 is not None
                and stored_md5 != md5_base64):
            raise ValueError(f'GCS object exists with different content: {key}')
        if stored_sha is None and stored_md5 is None:
            raise ValueError(f'GCS object exists without a matching digest: {key}')
        return head

    def download(self, key, path, *, generation=None, max_bytes=256 * 1024 * 1024, deadline_check=None):
        if deadline_check:
            deadline_check()
        meta = self.head(key) if generation is None else json.loads(self.api._request('GET', self._url(key, {'generation': generation})))
        size = int(meta['size'])
        if size > max_bytes:
            raise ValueError('GCS object exceeds max_bytes')
        url = self._url(key, {'alt': 'media', 'generation': meta['generation']})
        request = urllib.request.Request(url, headers={'Authorization': 'Bearer ' + self.api.token_provider()})
        target = Path(path)
        temporary = target.with_name(target.name + '.' + uuid.uuid4().hex + '.part')
        digest = hashlib.sha256()
        count = 0
        try:
            with self.api.opener(request, timeout=300) as response, temporary.open('xb') as output:
                while True:
                    if deadline_check:
                        deadline_check()
                    read = getattr(response, 'read1', response.read) if deadline_check else response.read
                    chunk = read(1024 * 1024)
                    if not chunk:
                        break
                    count += len(chunk)
                    if count > size or count > max_bytes:
                        raise ValueError('GCS object exceeds declared size')
                    digest.update(chunk)
                    output.write(chunk)
            if deadline_check:
                deadline_check()
            if count != size or (meta.get('metadata', {}).get('sha256') and digest.hexdigest() != meta['metadata']['sha256']):
                raise ValueError('GCS object integrity mismatch')
            temporary.replace(target)
        except urllib.error.HTTPError as exc:
            raise ApiError(exc.code, exc.read().decode('utf-8', 'replace')) from exc
        finally:
            temporary.unlink(missing_ok=True)
        return meta

    def list(self, prefix):
        token = None
        for _ in range(1000):
            query = {'prefix': prefix, 'maxResults': 1000}
            if token:
                query['pageToken'] = token
            page = json.loads(self.api._request('GET', self.base + '?' + urllib.parse.urlencode(query)))
            yield from page.get('items', [])
            token = page.get('nextPageToken')
            if not token:
                return
        raise ValueError('GCS listing exceeds bound')
