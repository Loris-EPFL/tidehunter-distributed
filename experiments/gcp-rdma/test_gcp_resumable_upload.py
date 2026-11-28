"""Resumable uploads over a fake storage transport; no network."""
import base64
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
import urllib.error
import urllib.parse
from unittest import mock

import gcp_api
from gcp_api import GoogleApi, ObjectStore


class Response(io.BytesIO):
    def __init__(self, body=b'', *, status=200, headers=None):
        super().__init__(body)
        self.status = status
        self.headers = headers or {}

    def getheader(self, name, default=None):
        for key, value in self.headers.items():
            if key.lower() == name.lower():
                return value
        return default

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def md5_base64(data):
    return base64.b64encode(hashlib.md5(data).digest()).decode('ascii')


class FakeTransport:
    """A storage JSON API that commits chunks and can lose one response."""

    def __init__(self):
        self.objects = {}
        self.sessions = {}
        self.requests = []
        self.conflict_at_initiation = False
        self.timeout_after_commit = None
        self.timeout_after_finalize = False
        self.chunk_puts = 0

    def seed(self, key, data, *, metadata=None, alter=None):
        stored = bytes(alter if alter is not None else data)
        self.objects[key] = dict(
            name=key, size=str(len(data)), generation='7',
            metadata=metadata or {'sha256': hashlib.sha256(stored).hexdigest()},
            md5Hash=md5_base64(stored), data=stored)

    def __call__(self, request, timeout):
        parsed = urllib.parse.urlparse(request.full_url)
        body = request.data.read() if hasattr(request.data, 'read') else (request.data or b'')
        headers = {key.lower(): value for key, value in request.headers.items()}
        content_range = headers.get('content-range')
        self.requests.append((request.get_method(), request.full_url, content_range, timeout))
        if parsed.path.endswith('/o') and 'uploadType=resumable' in parsed.query:
            query = urllib.parse.parse_qs(parsed.query)
            key = query['name'][0]
            if self.conflict_at_initiation:
                raise urllib.error.HTTPError(
                    request.full_url, 412, 'precondition', {}, io.BytesIO(b'exists'))
            name = json.loads(body)['name']
            self.sessions[str(len(self.sessions) + 1)] = dict(
                key=key, name=name, metadata=json.loads(body)['metadata'],
                size=int(headers['x-upload-content-length']),
                data=bytearray(), committed=0, complete=False)
            return Response(status=200, headers={
                'Location': 'http://fake/session/' + str(len(self.sessions))})
        if parsed.path.endswith('/o') and 'uploadType=multipart' in parsed.query:
            description, payload = self.multipart(request, body)
            self.objects[description['name']] = dict(
                name=description['name'], size=str(len(payload)), generation='1',
                metadata=dict(description['metadata']),
                md5Hash=md5_base64(payload), data=payload)
            return Response(json.dumps(dict(
                name=description['name'], size=str(len(payload)), generation='1',
                metadata=description['metadata'])).encode())
        if parsed.path.startswith('/session/'):
            session = self.sessions[parsed.path.rsplit('/', 1)[1]]
            if session['complete']:
                return Response(self.receipt(session))
            if content_range == f"bytes */{session['size']}":
                return self.incomplete(session)
            start, end = content_range.split(' ')[1].split('/')[0].split('-')
            start, end = int(start), int(end)
            if start != session['committed']:
                return Response(b'bad offset', status=400)
            session['data'][start:end + 1] = body
            session['committed'] = end + 1
            self.chunk_puts += 1
            if self.chunk_puts == self.timeout_after_commit:
                raise TimeoutError('simulated lost response')
            if session['committed'] == session['size']:
                session['complete'] = True
                self.objects[session['key']] = dict(
                    name=session['key'], size=str(session['size']), generation='1',
                    metadata=dict(session['metadata']),
                    md5Hash=md5_base64(bytes(session['data'])),
                    data=bytes(session['data']))
                if self.timeout_after_finalize:
                    raise TimeoutError('simulated lost final receipt')
                return Response(self.receipt(session))
            return self.incomplete(session)
        # GET object metadata (head) and other JSON reads.
        key = urllib.parse.unquote(parsed.path.rsplit('/o/', 1)[1])
        if key not in self.objects:
            raise urllib.error.HTTPError(
                request.full_url, 404, 'missing', {}, io.BytesIO(b'missing'))
        stored = self.objects[key]
        return Response(json.dumps({k: v for k, v in stored.items() if k != 'data'}).encode())

    @staticmethod
    def multipart(request, body):
        boundary = request.headers['Content-type'].split('boundary=', 1)[1].encode()
        parts = body.split(b'--' + boundary)
        description = json.loads(parts[1].split(b'\r\n\r\n', 1)[1])
        payload = parts[2].split(b'\r\n\r\n', 1)[1]
        if payload.endswith(b'\r\n'):
            payload = payload[:-2]
        return description, payload

    def incomplete(self, session):
        headers = {}
        if session['committed']:
            headers['Range'] = f"bytes=0-{session['committed'] - 1}"
        return Response(b'', status=308, headers=headers)

    def receipt(self, session):
        return json.dumps(dict(
            name=session['key'], size=str(session['size']), generation='1',
            metadata=dict(session['metadata']))).encode()


def store_for(transport):
    api = GoogleApi('project', token_provider=lambda: 'token',
                    opener=transport, endpoint='http://fake')
    return ObjectStore(api, 'bucket')


class ResumableUpload(unittest.TestCase):
    def setUp(self):
        self.transport = FakeTransport()
        self.store = store_for(self.transport)
        patches = [mock.patch.object(gcp_api, 'RESUMABLE_THRESHOLD', 1024),
                   mock.patch.object(gcp_api, 'RESUMABLE_CHUNK_SIZE', 512),
                   mock.patch.object(gcp_api, 'time')]
        for patcher in patches:
            patcher.start()
            self.addCleanup(patcher.stop)

    def chunk_ranges(self):
        return [entry[2] for entry in self.transport.requests if entry[2] is not None]

    def test_a_body_above_the_threshold_uses_resumable_chunks(self):
        body = bytes(range(256)) * 8
        receipt = self.store.put('evidence/samples.csv', body,
                                 if_generation_match=0,
                                 metadata={'kind': 'cell-evidence'})
        initiation = self.transport.requests[0]
        self.assertEqual(initiation[0], 'POST')
        self.assertIn('uploadType=resumable', initiation[1])
        self.assertEqual(self.chunk_ranges(),
                         ['bytes 0-511/2048', 'bytes 512-1023/2048',
                          'bytes 1024-1535/2048', 'bytes 1536-2047/2048'])
        self.assertEqual(int(receipt['generation']), 1)
        self.assertEqual(self.transport.objects['evidence/samples.csv']['data'], body)
        self.assertEqual(self.transport.objects['evidence/samples.csv']['metadata'],
                         {'kind': 'cell-evidence',
                          'sha256': hashlib.sha256(body).hexdigest()})

    def test_a_small_body_keeps_the_single_multipart_request(self):
        body = b'x' * 100
        self.store.put('small.json', body, if_generation_match=0)
        self.assertEqual(len(self.transport.requests), 1)
        method, path, _, timeout = self.transport.requests[0]
        self.assertEqual(method, 'POST')
        self.assertIn('uploadType=multipart', path)
        self.assertEqual(timeout, 30)
        self.assertNotIn('/session/', path)

    def test_a_lost_chunk_response_resumes_from_the_server_offset(self):
        body = bytes(range(256)) * 6
        self.transport.timeout_after_commit = 2
        receipt = self.store.put('evidence/samples.csv', body,
                                 if_generation_match=0)
        ranges = self.chunk_ranges()
        self.assertEqual(ranges, ['bytes 0-511/1536', 'bytes 512-1023/1536',
                                  'bytes */1536', 'bytes 1024-1535/1536'])
        self.assertEqual(int(receipt['generation']), 1)
        self.assertEqual(self.transport.objects['evidence/samples.csv']['data'], body)

    def test_a_lost_final_receipt_completes_through_the_status_probe(self):
        body = bytes(range(256)) * 8
        self.transport.timeout_after_finalize = True
        receipt = self.store.put('evidence/samples.csv', body,
                                 if_generation_match=0)
        self.assertEqual(int(receipt['generation']), 1)
        self.assertIn('bytes */2048', self.chunk_ranges())
        self.assertEqual(self.transport.objects['evidence/samples.csv']['data'], body)

    def test_an_identical_existing_object_after_a_lost_response_is_success(self):
        body = bytes(range(256)) * 8
        self.transport.seed('evidence/samples.csv', body)
        self.transport.conflict_at_initiation = True
        receipt = self.store.put('evidence/samples.csv', body,
                                 if_generation_match=0)
        self.assertEqual(receipt['generation'], '7')
        self.assertEqual(self.chunk_ranges(), [])
        self.assertEqual(len(self.transport.objects), 1)

    def test_a_different_existing_object_is_an_error(self):
        body = bytes(range(256)) * 8
        self.transport.seed('evidence/samples.csv', body,
                            alter=bytes(reversed(body)))
        self.transport.conflict_at_initiation = True
        with self.assertRaisesRegex(ValueError, 'different content'):
            self.store.put('evidence/samples.csv', body, if_generation_match=0)

    def test_the_explicit_local_rehearsal_store_keeps_multipart(self):
        transport = FakeTransport()
        api = GoogleApi('project', token_provider=lambda: 'rehearsal',
                        opener=transport, endpoint='http://127.0.0.1:9')
        store = ObjectStore(api, 'bucket')
        body = bytes(range(256)) * 8
        with mock.patch.dict('os.environ',
                             {gcp_api.REHEARSAL_ENDPOINT: 'http://127.0.0.1:9'}):
            receipt = store.put('rehearsal/package.tar', body,
                                if_generation_match=0)
        self.assertEqual(len(transport.requests), 1)
        self.assertIn('uploadType=multipart', transport.requests[0][1])
        self.assertEqual(int(receipt['size']), len(body))
        self.assertEqual(transport.objects['rehearsal/package.tar']['data'], body)

    def test_a_file_above_the_threshold_uses_resumable_chunks(self):
        body = b'z' * 2000
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'package.tar'
            path.write_bytes(body)
            receipt = self.store.upload('packages/package.tar', path,
                                        if_generation_match=0)
        self.assertEqual(self.chunk_ranges(),
                         ['bytes 0-511/2000', 'bytes 512-1023/2000',
                          'bytes 1024-1535/2000', 'bytes 1536-1999/2000'])
        self.assertEqual(int(receipt['generation']), 1)
        self.assertEqual(self.transport.objects['packages/package.tar']['data'], body)


if __name__ == '__main__':
    unittest.main()
