# Local, Codex Cloud and GitHub test environments

This guide separates software correctness from real RDMA-hardware validation.
The shared entry points do not launch cloud resources, use cloud credentials,
run the large benchmark campaign or change production transport selection.

## What Codex Cloud can test

| Environment / suite | What it exercises | What it does not establish |
|---|---|---|
| Native and distributed Rust tests | WAL/recovery/publication rules, TCP/mTLS, cache and adapter behavior | Independent-device scaling or datacenter latency |
| GCP campaign (`experiments/gcp-rdma`) | Distributed-KV comparison — native, TCP, portable verbs, Valkey TCP/RDMA, Garnet and Kvrocks — on separate hosts, with activity and state proofs | Anything not explicitly measured in that campaign; Sui replay; cluster latency |
| Offline Python harness tests | Source/config identity, result validation, supervisor lifecycle and cleanup decisions without cloud calls | Actual allocation, device access or cluster shutdown |


No RDMA device is assumed in a Codex Cloud container or standard GitHub runner.
A Cloud task can orchestrate an explicitly authorized external hardware campaign,
but the RDMA peers must execute on the suitable hosts. An Internet/VPN connection
does not turn the Cloud container into an RDMA peer.

Do not run every ignored test in Cloud. Hardware absence must not be hidden by a
TCP fallback or reported as a passing hardware test.

## Kernel NVMe/TCP recovery in GitHub Actions

The kernel job uses one binary and a real loopback NVMe/TCP target. Its gating
single-owner qualification runs the same four-epoch sequence as the cloud
qualifier: an initial open, a graceful reopen, a coordinator child that exits
without dropping the database or checkpointing, then a recovery open by the
parent. The four-owner admission and second-open proof is gating. The `--wal-prewrite`
pass is also gating.
CI uses 8 MiB WAL members with 4 MiB fragments to keep the real member and
fragment crossings small. Cloud qualification keeps its 1 GiB members.

The `kernel-nvme-tcp-*` artifact retains per-history timings, cleanup evidence,
and the Rust qualifier's phase, child-ready receipt, and log on failure. These
are functional checks, not RDMA, independent media, or performance evidence.
Cloud qualification runs through [`experiments/gcp-rdma`](../../experiments/gcp-rdma/) (see also [GCP RDMA minimum access](GCP_RDMA_MINIMUM_ACCESS.md)).

## Shared commands

Run these from the checkout root. The Python runner itself resolves the repository
root, so an absolute path to it also works from another current directory.

```sh
bash .github/scripts/setup.sh core
python3 .github/scripts/checks.py native
python3 .github/scripts/checks.py distributed
python3 .github/scripts/checks.py harness
```

Profiles:

| Profile | Requested coverage |
|---|---|
| `format` | Repository Rust formatting check |
| `lint` | Strict default/distributed engine lint |
| `native` | Native/default Rust tests |
| `distributed` | Experimental distributed engine tests with TCP and existing local fixtures |
| `harness` | Existing offline kv-comparison and GCP harness/analysis unit suites |
| `all` | The shared check set |

Preparation is explicit. Ordinary checks must not install packages or rewrite a
lockfile. A requested profile fails when its dependencies or selected tests are
unavailable.
A reduced environment may intentionally request a smaller profile set, but must
report exactly that coverage rather than claim `all` passed.

Hosted runs split a profile with `--shards N --index I`. Each shard lists the
live test names of every cargo test target, runs every Nth name with `--exact`
and fails when it runs fewer tests than it selected. Local runs omit both flags
and keep the whole profile. A shard with no assigned name runs nothing.

Python 3.11 or newer is required. Setup prepares PyYAML and boto3 for the exact
interpreter used by the runner. `TIDEHUNTER_SETUP_SKIP_APT=1` is only for a machine
with the required native/Python dependencies already available; it is not a
dependency bootstrap mode. An existing isolated Python environment is suitable.
Setup reuses `clang` and `cmake` executables already on `PATH`, including
hosted-runner installations outside apt. It reuses a readable C `libclang` shared
library in `LIBCLANG_PATH` or the standard LLVM/multiarch library directories;
the C++-only `libclang-cpp` library does not qualify. Missing tools are still
installed. This avoids downloading a second CMake or the static Clang SDK just
because its apt metapackage is absent. The 300-second apt-update and 600-second
apt-install limits remain unchanged.

Concurrency fixtures use explicit gates and observable storage, publication and
recovery state. Per-stage diagnostic completion counters are not scheduling
barriers; a fast preparation may finish before a durable reply arrives.

The optional MCP-SDK test and opt-in real-systemd exercise can be skipped by their
existing test decorators; their skipped counts are not executed coverage. The
offline profile rejects `TH_TEST_SYSTEMD=1` rather than touching a real service.

Cargo checks use `--locked --offline`. Dependency fetching and toolchain preparation
belong to `setup.sh`, not a timed test or hidden fallback.

Formatting and strict linting can reveal unrelated pre-existing work in a dirty
checkout. Do not format or relax inherited runtime code merely to hide a failure;
identify and report it, and keep the scope of any fix explicit.

## Codex Cloud setup

1. Push the intended source/tests/workflow commits to the fork. Cloud cannot
   validate uncommitted laptop files or implicitly read sibling repositories.
2. Connect/select `Loris-EPFL/tidehunter-distributed` and the intended branch/commit.
3. Create a Cloud environment and configure its install step to run
   `bash .github/scripts/setup.sh core` from the engine checkout root.
4. Permit dependency downloads during preparation. Publish the tested environment.
   In the current Cloud UI, use the prepared Install script; the legacy GitHub
   integration environment calls this a setup script.
5. Start a fresh task against the intended commit and run the desired shared
   profiles. Loopback TCP cases require permission to create local sockets. If that is prohibited, report the requested suite failure;
   do not call skipped integration work a pass.
6. Keep cloud credentials and paid-cluster permission out of this correctness
   environment. Native Codex GitHub code review is enabled separately in account/
   repository settings; adding scripts or `AGENTS.md` does not enable it.

References: [current Cloud environments](https://learn.chatgpt.com/docs/environments/cloud-environments),
[legacy integration environments](https://learn.chatgpt.com/docs/environments/cloud-environment),
[Codex GitHub review setup](https://learn.chatgpt.com/docs/third-party/github).

### Copy-paste settings for the existing two-repository Cloud environment

These blocks retain the existing native-tools virtual environment, Clang 19
headers and both Rust toolchains. They assume the checkouts are
`/workspace/tidehunter-distributed` and `/workspace/sui-tidehunter-distributed`.
Push the shared `.github/scripts/setup.sh` and `.github/scripts/checks.py` files
to the engine branch selected in Cloud before using this install script.
Do not replace the Clang bootstrap with the generic Ubuntu apt setup.

#### Frontend-owned environment variables

Set these values in the Cloud environment UI, with Environment ownership.
They are the single source of truth: the install script and generated `env.sh`
must not redefine them. Enter literal values without shell quotes or `export`.

| Variable | Value |
|---|---|
| `CARGO_HOME` | `/workspace/.cargo` |
| `RUSTUP_HOME` | `/workspace/.rustup` |
| `CARGO_BUILD_JOBS` | `4` |
| `CARGO_PROFILE_DEV_DEBUG` | `0` |
| `CARGO_PROFILE_TEST_DEBUG` | `0` |
| `RUST_TEST_THREADS` | `2` |
| `LIBCLANG_PATH` | `/usr/lib/llvm-19/lib` |
| `PROTOC` | `/workspace/cloud-setup/native-tools/bin/protoc` |
| `BINDGEN_EXTRA_CLANG_ARGS` | `-resource-dir=/workspace/cloud-setup/sysroot/usr/lib/llvm-19/lib/clang/19` |

The complete `PROTOC` and `BINDGEN_EXTRA_CLANG_ARGS` values above must be present,
even when the UI truncates their display. Keep `sh.rustup.rs` allowed for a fresh
Rust bootstrap. Changing only the generated file would be undone by the next
installation; replace the saved Install script with the block below, prepare and
republish the environment, then start a new task.

#### Install script

Copy the entire block into the Cloud **Install script** field. It prepares
dependencies and runs readiness checks during environment preparation, not on
every task startup. The Sui command remains a native storage baseline.

```bash
#!/usr/bin/env bash
set -euo pipefail

: "${CARGO_HOME:?Set CARGO_HOME in the Cloud UI}"
: "${RUSTUP_HOME:?Set RUSTUP_HOME in the Cloud UI}"
export PATH="$CARGO_HOME/bin:$PATH"

mkdir -p /workspace/cloud-setup

if ! command -v rustup >/dev/null 2>&1; then
  curl --fail --location https://sh.rustup.rs -o /tmp/cloud-rustup-init.sh
  sh /tmp/cloud-rustup-init.sh -y --no-modify-path --profile minimal --default-toolchain none
fi

rustup toolchain install 1.90 1.96.1 --profile minimal

if [ ! -x /workspace/cloud-setup/native-tools/bin/python ]; then
  python3 -m venv /workspace/cloud-setup/native-tools
fi

/workspace/cloud-setup/native-tools/bin/pip install --disable-pip-version-check \
  cmake==3.31.6 ninja==1.11.1.4 protoc-wheel-0==29.3 \
  PyYAML==6.0.2 boto3==1.35.99

mkdir -p \
  /workspace/cloud-setup/apt/lists/partial \
  /workspace/cloud-setup/apt/cache/archives/partial \
  /workspace/cloud-setup/sysroot

printf '%s\n' \
  'deb [signed-by=/usr/share/keyrings/debian-archive-keyring.gpg] https://deb.debian.org/debian trixie main' \
  > /workspace/cloud-setup/apt/sources.list

apt-get \
  -o Dir::State::lists=/workspace/cloud-setup/apt/lists \
  -o Dir::Cache=/workspace/cloud-setup/apt/cache \
  -o Dir::Etc::sourcelist=/workspace/cloud-setup/apt/sources.list \
  -o Dir::Etc::sourceparts=- update

(
  cd /workspace/cloud-setup/apt
  apt-get \
    -o Dir::State::lists=/workspace/cloud-setup/apt/lists \
    -o Dir::Etc::sourcelist=/workspace/cloud-setup/apt/sources.list \
    -o Dir::Etc::sourceparts=- download libclang-common-19-dev
)

for package in /workspace/cloud-setup/apt/libclang-common-19-dev_*.deb; do
  dpkg-deb -x "$package" /workspace/cloud-setup/sysroot
done

cat > /workspace/cloud-setup/env.sh <<'ENV'
: "${CARGO_HOME:?Set CARGO_HOME in the Cloud UI}"
: "${RUSTUP_HOME:?Set RUSTUP_HOME in the Cloud UI}"
export PATH="$CARGO_HOME/bin:/workspace/cloud-setup/native-tools/bin:$PATH"
ENV

. /workspace/cloud-setup/env.sh

command -v gcc g++ make pkg-config cmake ninja protoc
[ -r "$LIBCLANG_PATH/libclang-19.so.1" ]

cd /workspace/tidehunter-distributed

# Reuse the native prerequisites above. This adds rustfmt/clippy and
# fetches locked engine dependencies.
TIDEHUNTER_SETUP_SKIP_APT=1 bash .github/scripts/setup.sh core

# Engine readiness includes distributed coverage.
python3 .github/scripts/checks.py all

cd /workspace/sui-tidehunter-distributed

# Native Sui/Tidehunter baseline, not distributed checkpoint replay.
USE_TIDEHUNTER=1 SUI_SKIP_SIMTESTS=1 \
  cargo test --locked -p typed-store --features tidehunter --lib
```

The exact interpreter used by the shared runner must be Python 3.11 or newer.
The install script does not launch cloud resources, start a validator or alter project
manifests/lockfiles. A missing native prerequisite must be reported rather than
hidden by skipping a requested check.

#### Start skill

Copy the entire block into the Cloud **Start skill** field:

```text
Use the existing checkouts at /workspace/tidehunter-distributed and
/workspace/sui-tidehunter-distributed. Tasks are already isolated.
Do not create a Git worktree unless explicitly requested.

Source /workspace/cloud-setup/env.sh in every shell before invoking
Rust, Python checks or native build tools. Each repository's
rust-toolchain.toml selects its Rust version. Dependencies and build
outputs are retained. No persistent service is required.
Cloud frontend variables own build settings and tool paths. The sourced
env.sh derives search paths without overriding those frontend values.

During environment preparation, do not modify tracked source files,
manifests or lockfiles. During coding tasks, make the requested
changes and follow the applicable AGENTS.md instructions.

For Tidehunter, run the shared check runner from its checkout root:
  python3 .github/scripts/checks.py PROFILE

Profiles are format, lint, native, distributed, harness and all. Run
the profiles relevant to the change. Run all before claiming full
engine readiness. These checks use locked, offline Cargo dependencies.
Do not run every ignored test.

For the native Sui storage baseline, run from the Sui checkout:
  USE_TIDEHUNTER=1 SUI_SKIP_SIMTESTS=1 cargo test --locked \
    -p typed-store --features tidehunter --lib

Allow at least 10 minutes for Sui builds/tests. Both the feature and
USE_TIDEHUNTER are required. Inspect the effective Tidehunter
dependency before claiming sibling-fork integration. Native
typed-store results do not prove distributed Sui checkpoint behavior.
Do not silently replace a Git dependency with a sibling path.
Distributed Sui validation requires the compatible committed branch,
matching dependency layout, sharded-wal feature and shard configuration.

Use the environment Install script if dependencies need refreshing.
Do not alter manifests or lockfiles merely to make preparation pass.
Do not rerun the full installation at every task startup.

Cloud software tests do not prove RDMA hardware behavior or cluster
performance. Use the GCP campaign pipeline
(`experiments/gcp-rdma`) for those measurements, subject to user authorization.
Do not launch GCP
resources as part of environment setup. Full validator, frontend
and live-network deployment are outside this library workflow.

Report actual test counts, failures, ignored tests and skipped checks.
Do not treat skipped hardware tests as passed validation.
```

#### Sui dependency and publication checks

The Cloud checkout may differ from the laptop checkout. Inspect its effective
dependency before claiming distributed integration:

```bash
. /workspace/cloud-setup/env.sh
cd /workspace/sui-tidehunter-distributed
cargo tree --locked --offline \
  -p typed-store --features tidehunter --depth 1
```

The native `tidehunter` feature alone does not select remote shard storage.
Remote storage needs `sharded-wal` and its exact namespace configuration.
The checkpoint builder stages an explicit local-engine override in owned source
copies and records the resolved revisions. Do not alter the Cloud installation's
manifests or lockfiles merely to make a checkout layout fit.

Save and republish the environment, then start a new task. Existing tasks retain
their old environment. The copied install script requires validation in that
Cloud environment: local shell-syntax checks and earlier component results below
are not proof that this complete Cloud installation has succeeded.

## GitHub Actions

The maintained workflows use the same commands, not a second test implementation.
CI correctness jobs use ordinary Linux runners, bounded execution and read-only
repository permissions. They do not receive AWS credentials or execute privileged
untrusted-PR checkouts.

The existing large native benchmark workflow is a manual operation, separate from
required PR CI. Configure the `benchmarks` GitHub environment with the required
reviewer/branch protections supported by the repository's GitHub plan before
allowing a sensitive self-hosted runner. Committing `environment: benchmarks`
does not create those approval rules. Do not attach a general-purpose persistent
runner to untrusted pull requests.

Benchmarks use run-owned data directories and retain result artifacts; they do
not delete a shared `/opt/sui/db` dataset. A cancelled correctness job is safe to
replace with a newer revision; cancellation is not a cluster termination policy.

The supported manual choices are `all`, `read_window`, `index` and `benchmark`.
`read_window` runs a bounded in-memory program.
The large index/general datasets remain manual-only and require adequate space.

References: [GitHub self-hosted runner security](https://docs.github.com/en/actions/reference/security/secure-use#hardening-for-self-hosted-runners)
and [environment approval controls](https://docs.github.com/en/actions/reference/workflows-and-actions/deployments-and-environments).

## Preserve local and cloud validation

The cloud campaign lives in [`experiments/gcp-rdma`](../../experiments/gcp-rdma/)
([minimum access](GCP_RDMA_MINIMUM_ACCESS.md)), activated only through the
protected `bench/gcp-rdma` branch with `GCP_BENCH_ENABLED=true`.

For the next explicitly authorized hardware campaign:

- Rebuild and hash-bind the current engine, native/remote Sui and audit/transport
  binaries. Verify their source/config/provider identities on the target hosts.
- Use separate storage hosts/NVMe devices and real RDMA NICs.
  Preserve positive per-host hardware activity proof and complete replay/state
  audits. A software result cannot replace either proof.
- Keep native controls, durability guarantees, cache modes and clean/profiled
  populations matched. The shared laptop SSD and Cloud container timings are
  not independent-NVMe or hardware-RDMA performance measurements.
- Preserve the campaign's independent deadline, complete/partial export and
  exact-owned-resource termination. Secure results before normal teardown;
  failures must not leave paid hosts waiting for an offline analysis.
- Verify retrieval before removing result storage/support resources. Do not modify
  another user's resources or historical hash-bound benchmark evidence.

The correctness profiles above do not launch cloud resources or change the
runtime transport, wire protocol or WAL format. Scoped guidance is in
`.github/AGENTS.md`; the pre-existing root guidance is retained.

