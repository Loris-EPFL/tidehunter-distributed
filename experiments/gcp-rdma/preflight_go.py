#!/usr/bin/env python3
"""Run the local, pre-resource controller admission for one GO offline."""
import argparse
import json
from pathlib import Path
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('go', type=Path)
    args = parser.parse_args()
    go = json.loads(args.go.read_text())
    repo = Path(go['repo']).resolve(strict=True)
    sys.path[:0] = [str(repo / 'experiments/gcp-rdma'),
                    str(repo / 'experiments/kv-comparison')]
    sys.dont_write_bytecode = True
    import manual_campaign
    print(json.dumps(manual_campaign.offline_preflight(go), indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
