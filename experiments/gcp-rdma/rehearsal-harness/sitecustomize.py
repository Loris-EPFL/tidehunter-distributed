"""Load the rehearsal cloud-boundary patches in every guest Python process."""
import os
import sys
import time
from pathlib import Path

SOURCE = Path(os.environ.get(
    'TIDEHUNTER_REHEARSAL_SOURCE',
    str(Path('/rehearsal/src/experiments/gcp-rdma'))))
if not SOURCE.is_dir():
    SOURCE = Path(__file__).resolve().parents[1]
if SOURCE.is_dir() and str(SOURCE) not in sys.path:
    sys.path.insert(0, str(SOURCE))

if (os.environ.get('TIDEHUNTER_REHEARSAL') == '1'
        and Path(sys.argv[0]).name not in ('systemd-run', 'systemctl', 'journalctl')):
    # A raised exception here is logged and swallowed by CPython's site
    # machinery, so the guard terminates the process instead: a guest process
    # that cannot bind the rehearsed adapters must never run an API call.
    try:
        import ipaddress
        import socket
        import urllib.parse
        import urllib.request

        import rehearse_launch_site
        rehearse_launch_site.install()
        import gcp_api
        if not callable(getattr(gcp_api, 'rehearsal_api', None)):
            raise RuntimeError('rehearsal patches bound to a non-rehearsal gcp_api')
        if gcp_api.rehearsal_api() is None or gcp_api.rehearsal_endpoint() is None:
            raise RuntimeError('rehearsal API or store endpoint is not set')
        import resource_accounting  # noqa: F401  (imported by the patch above)
    except BaseException:
        import traceback
        traceback.print_exc()
        os._exit(97)

    # Real egress block: no Python process may reach a public host in this
    # rehearsal. Loopback, private addresses and the fake metadata name are the
    # only permitted targets; the store and control plane are both loopback.
    _original_open = urllib.request.OpenerDirector.open

    def _guarded_open(self, fullurl, data=None,
                      timeout=socket._GLOBAL_DEFAULT_TIMEOUT):
        url = (fullurl.full_url if isinstance(fullurl, urllib.request.Request)
               else str(fullurl))
        parsed = urllib.parse.urlsplit(url)
        host = parsed.hostname or ''
        allowed = False
        if parsed.scheme == 'http':
            if host in ('localhost', 'metadata.google.internal'):
                allowed = True
            else:
                try:
                    address = ipaddress.ip_address(host)
                except ValueError:
                    allowed = False
                else:
                    allowed = address.is_loopback or address.is_private
        if not allowed:
            raise PermissionError('rehearsal egress blocked: ' + url)
        return _original_open(self, fullurl, data=data, timeout=timeout)

    urllib.request.OpenerDirector.open = _guarded_open
