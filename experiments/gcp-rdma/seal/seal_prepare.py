#!/usr/bin/env python3
"""Run prepare.prepare with the tracked --target-dir build path.

prepare.py's container profile normally compiles into a fresh
``<output>/build/target``. This driver keeps every other prepare.py step
(snapshot, FDB client, ABI admission, staging, qualification, receipt) and
replaces only the low-level docker invocation with one that adds
``cloud_package.py build --target-dir <cache>``. The target cache and the
container HOME are bind-mounted, so no second Cargo tree is created.

A disk guard refuses to start or continue a step that would leave the host
below 100 GB decimal free.
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

# The workstation floor is 100 GB decimal. CI sets a smaller floor because the
# hosted runner has less free space and the seal writes only its own tree.
MIN_FREE_BYTES = int(os.environ.get('SEAL_MIN_FREE_BYTES', 100_000_000_000))
BUILD_MARGIN_BYTES = 600_000_000      # headroom for qualification artifacts
SEAL_ROOT = Path(__file__).resolve().parent


def free_bytes():
    stats = os.statvfs('/')
    return stats.f_bavail * stats.f_frsize


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--worktree', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--revision', required=True)
    parser.add_argument('--spec', type=Path, required=True)
    parser.add_argument('--nvmet-fix', type=Path, required=True)
    parser.add_argument('--deadline', type=int, default=10800)
    parser.add_argument('--target-dir', type=Path, required=True)
    parser.add_argument('--container-home', type=Path, required=True)
    parser.add_argument('--image', default='tidehunter-gcp-build:latest')
    parser.add_argument('--paper-client', action='store_true',
                        help='also build and seal runtime/bin/paper-benchmark (a paper window is sealed)')
    args = parser.parse_args()

    worktree = args.worktree.resolve(strict=True)
    target = args.target_dir.resolve(strict=True)
    container_home = args.container_home.resolve()
    container_home.mkdir(parents=True, exist_ok=True)

    free = free_bytes()
    if free < MIN_FREE_BYTES + BUILD_MARGIN_BYTES:
        raise SystemExit('disk guard: %d free bytes would not keep 100 GB after the build step' % free)

    sys.path[:0] = [str(worktree / 'experiments/gcp-rdma'),
                    str(worktree / 'experiments/kv-comparison')]
    sys.dont_write_bytecode = True
    import prepare
    import cloud_package
    import ci_prepare

    original_bounded = ci_prepare.bounded

    def guarded_bounded(command, deadline, *, environment=None, cwd=None):
        remaining = free_bytes()
        if remaining < MIN_FREE_BYTES:
            raise SystemExit('disk guard: %d free bytes before %s' % (remaining, command[0]))
        return original_bounded(command, deadline, environment=environment, cwd=cwd)

    ci_prepare.bounded = guarded_bounded
    prepare.ci_prepare.bounded = guarded_bounded

    def container_build(engine, output, image_name, timeout, deadline, with_valkey,
                        *, focused=False, focused_valkey=False, admission_options=False,
                        paper_client=False):
        if focused or focused_valkey or admission_options:
            raise ValueError('seal.sh only builds the standard unfocused profile')
        image = cloud_package.command(['docker', 'image', 'inspect', '--format', '{{.Id}}', image_name])
        if not image.startswith('sha256:') or len(image) != 71:
            raise ValueError('Docker did not resolve the build image to an immutable image ID')
        valkey_source = Path(os.environ.get('SEAL_VALKEY_SOURCE', '')).resolve(strict=True) \
            if os.environ.get('SEAL_VALKEY_SOURCE') else None
        for path in (engine, output, container_home, target, SEAL_ROOT) + ((valkey_source,) if valkey_source else ()):
            if ',' in str(path):
                raise ValueError('Docker mount paths cannot contain commas')
        import uuid
        owner = uuid.uuid4().hex
        name = 'tidehunter-gcp-build-' + owner
        expiry = int(time.time() + deadline - time.monotonic() - 1200)
        cloud_package.dump(output / 'build-container-owner.json',
                           {'name': name, 'owner': owner, 'deadline_epoch': expiry})
        argv = ['docker', 'run', '--rm', '--name', name,
                '--memory', '10g', '--memory-swap', '10g',
                '--label', 'io.tidehunter.gcp-build.owner=' + owner,
                '--user', f'{os.getuid()}:{os.getgid()}',
                '--mount', f'type=bind,src={engine},dst={engine},readonly',
                '--mount', f'type=bind,src={output},dst={output}',
                '--mount', f'type=bind,src={container_home},dst={output}/container-home',
                '--mount', f'type=bind,src={target},dst={target}',
                '--mount', f'type=bind,src={SEAL_ROOT},dst={SEAL_ROOT},readonly',
                *(('--mount', f'type=bind,src={valkey_source},dst={valkey_source},readonly')
                  if valkey_source else ()),
                '--workdir', str(engine),
                '--env', 'CARGO_BUILD_JOBS=2', '--env', 'CARGO_PROFILE_RELEASE_DEBUG=0',
                '--env', f'CLOUD_PACKAGE_BUILDER_IMAGE={image}',
                '--env', 'CLOUD_PACKAGE_BUILDER_RECIPE=experiments/gcp-rdma/Dockerfile.build',
                '--env', f'TIDEHUNTER_GCP_BUILD_DEADLINE_EPOCH={expiry}',
                '--env', 'TIDEHUNTER_GCP_BUILD_CHILD=0',
                '--env', f'SEAL_TARGET_DIR={target}',
                '--env', f'SEAL_BUILD_TIMEOUT={timeout}',
                *((f'--env', f'SEAL_VALKEY_SOURCE={valkey_source}') if valkey_source else ()),
                image, 'bash', str(SEAL_ROOT / 'container_target.sh'),
                str(engine), str(output), '1' if with_valkey else '0', '1' if paper_client else '0']
        try:
            ci_prepare.bounded(argv, deadline - 1200)
        finally:
            prepare.remove_build_container(name, owner)

    prepare.container_build = container_build
    receipt = prepare.prepare(worktree, args.output, args.revision, None, args.deadline,
                              spec_path=args.spec, build_container=args.image,
                              nvmet_fix_prefix=args.nvmet_fix, paper_client=args.paper_client)
    print(json.dumps(receipt, sort_keys=True))


if __name__ == '__main__':
    main()
