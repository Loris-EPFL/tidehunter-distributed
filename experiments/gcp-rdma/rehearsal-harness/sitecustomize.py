"""Load the rehearsal cloud-boundary patches in every guest Python process."""
import os
import sys
from pathlib import Path

SOURCE = Path(os.environ.get(
    'TIDEHUNTER_REHEARSAL_SOURCE',
    str(Path('/rehearsal/src/experiments/gcp-rdma'))))
if not SOURCE.is_dir():
    SOURCE = Path(__file__).resolve().parents[1]
if SOURCE.is_dir() and str(SOURCE) not in sys.path:
    sys.path.insert(0, str(SOURCE))

if (os.environ.get('TIDEHUNTER_REHEARSAL') == '1'
        and Path(sys.argv[0]).name not in ('systemd-run', 'systemctl')):
    import rehearse_launch_site
    rehearse_launch_site.install()
