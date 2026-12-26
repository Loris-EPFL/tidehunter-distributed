# Distributed TideHunter paper, conference version

Two-column USENIX-format paper on Distributed TideHunter. It is self-contained:
nothing here reads from `../paper/`, which holds the version of 18 December 2026.

## Build

- Style file: `usenix-2020-09.sty` (unmodified USENIX style file, SHA-256
  `2278c83173e084a00fcf76d3227acb971f5137ecea993a5b4e13a9b2bd67b45e`, from
  <https://www.usenix.org/sites/default/files/usenix-2020-09.sty>).
- From this directory: `latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex`.
- `python3 plots/check_text_numbers.py main.tex` must report `violations: 0`:
  the text types no measured number. It uses `\val{key}` from
  `data/numbers.tex`; an unknown key stops the build.

## Data and figures

1. `plots/extract_campaign.py --evidence-root <evidence-2026-12-24>` reads the
   raw case archives and build manifests and writes `data/`:
   `w1-rows.json` and `w3-rows.json` (distributed and single-node, 1, 4 and
   16 KiB), `wc-rows.json` (distributed overwrites with in-capsule data),
   `cases.json` (dataset, reopen times, revisions per case) and `restores.json`
   (the Sui restore pair). Each run row keeps the log and index bytes written
   between the open and the end of the measured phase, and for single-node runs
   the time of the index save the benchmark makes after the run
   (`benchmarks/paper-benchmark`, `save_index_at_phase_end`; the distributed
   client makes none, and its clean close is a snapshot without a forced
   flush, `hybrid/table.rs` `snapshot_with`). `make_numbers.py` checks that the
   runs that wrote more than 100 MB of index are those the setup text names. The
   evidence folder is `checkpoint-work/research/evidence-2026-12-24/` of the
   project root; it is not part of this repository.
2. `plots/make_figures.py` writes `figures/eval-*.pdf` and runs
   `plots/make_numbers.py`, which writes `data/numbers.tex`. Use the project
   virtual environment (`.venv/bin/python`, matplotlib and numpy).
3. `data/batch-parallel-rows.json` holds the single-node batched reads with
   reader threads (`read-batch-k16-c{1,16}`, width 16; `-w4` width 4; `-seq` and
   `read-c1` as controls), copied from
   `checkpoint-work/research/evidence-2026-12-24-batch/` (SHA-256
   `9d5cde5bc557ea3dbe95ad784a106d252f0c5e5c4f86f3087d4b8db92853667a`): engine
   69cf3e5c as in the first run, benchmark client 0cdac3e9, another machine of
   the same type, one run per case. The batched-read text and figure describe
   this series; the build stops without it.
4. Comparison with other stores: `plots/extract_comparison.py --nov10
   <curve-runs.csv> --memory <cross-figure-manifest-v3.json>
   --limits <client-limit.csv> --new <merged.csv>
   --configs <r6/results/controller.tar.gz>
   --configs <r7/results/controller.tar.gz>` writes
   `data/comparison-rows.json` with the SHA-256 of every source, and
   `make_figures.py` draws `figures/eval-compare-{read,write,batch}.pdf`;
   `make_numbers.py` checks the claims of Section Q7 against the rows.
   New rows carry `set=new` and the labels `th_distributed`, `th_single` and, for
   the batched reads of single-node TideHunter in parallel,
   `native_parallel_get`; both TideHunter systems need two runs per case.

   Client scheduling: the 3 to 7 November runs issued calls from one loop of the
   client; the 17 November runs (memory writes and reads at 512 B and 4 KiB) and
   single-node TideHunter from 16; each distributed TideHunter case used the
   count of the rows it is set against (1 for its point and batched reads at 64
   B, 256 B, 1, 8 and 64 KiB; 16 for writes and for reads at 512 B and 4 KiB).
   The client build of the TideHunter runs differs from that of the other
   stores. A point is marked client-limited when the client kept fewer than 14
   of its 16 calls in flight. The client times a call until its task resumes, so
   a marked latency may include delay inside the client. The 17 November reads
   at 512 B and 4 KiB of Valkey over RDMA and Kvrocks are quoted in the text,
   beside the distributed reads at those sizes, and are not drawn.

   Settings of the other stores (the red note in Q8). Machines: z4m-highmem-16.
   Each server had 16384 MiB and, in the runs of 3, 4 and 7 November, 8 of the
   16 processors; in the run of 17 November, 16. TiKV ran with
   `readpool.unified max-thread-count = 2` and `apply-pool-size = 1`, Kvrocks
   with `workers 2` (`experiments/kv-comparison/industry_service.py`, since
   `bab3c260d` of 3 November; the same line is in the 17 November package).
   The limits hold for the storage servers of all seven stores in the exports of
   3 and 7 November (FoundationDB's separate control process on the coordinator
   had 1 processor and 6144 MiB).
   Client connections: `benchmarks/kv-research/src/backends/industry.rs` holds one
   cluster connection (one per server) for Garnet and Kvrocks,
   `valkey_rdma.rs` (RDMA and TCP, `client = libvalkey`) a pool of 4 per server,
   and `tikv.rs` one `tikv-client` 0.4.0 `RawClient`, which caches one channel per
   server; the 16 callers share them (code at `bab3c260d` of 3 November and
   `84fac3ae6f` of 17 November). A live look on 25 December found Kvrocks using
   one worker thread per server
   (`checkpoint-work/research/NIGHT-LOG-2026-12-25.md`).
   Sources, under `checkpoint-work/` of the project root (deployment exports of
   each run unless said otherwise):
   - 3 November: `gcp-manual-run-b35a62e24b47faaf/priority-exports/nofile-recovery-2/controller.tar.gz`
   - 4 November: `gcp-manual-combined-prep-20261104/manual-live-nvmeof-read-observation-20261104T142730Z/canonical-terminal/expanded/deployments/`
   - 7 November: `benchmark-results/spdk-matched-storage-20261105T004442Z/A.tar.zst`,
     folder `gcp-full-matrix-campaign-20261106T213227Z-direct/extract/deployments/`
   - 17 November: `p13-cross-store-mid-CI-db1cd37/fleet-output/results/controller.tar.gz`
     and the package `package-root/package/bundle.tar.gz` of the same folder

5. Throughput over owners, from `scratch/W4/scaling-evidence/` of the project
   root (not in this repository):

       python3 plots/extract_scaling.py --fleet out-scale2-o1 \
           --fleet out-scale2-o3b --fleet out-scale2-o5b \
           --package packages/manifest-cd601303.json \
           --package packages/manifest-1c92af72.json \
           --overlap out-scale2-o5b:4096:read-batch-k16-c16-r2=3 \
           --overlap out-scale2-o5b:4096:read-c64-r3=3 \
           --campaign <evidence-2026-12-24>

   It writes `data/scaling-rows.json`, every run kept, with the SHA-256 of every
   source. A fleet folder holds `placement.json` and one `checkpoints/*.tar.gz`
   per value size. The one- and three-owner fleets ran package `cd601303`, the
   five-owner fleet `1c92af72`: the same engine and benchmark sources and
   `Cargo.lock` in two builds, which the script checks. A 3-second live sample
   (reported by the campaign runner) overlapped two five-owner runs; they are
   kept and marked. The script stops if fleets are not spread over availability
   domains, differ in in-capsule size or WAL preallocation, or in data size
   within a value size, or if a value size has one owner count only.

6. Reads over the I/O queues per owner, from the same folder:

       python3 plots/extract_queues.py --run out-queues --run out-queues16b \
           --package packages/manifest-8a6bbe55.json \
           --like packages/manifest-cd601303.json

   It writes `data/queue-rows.json`. The queue experiments (one owner, 48 GB of
   4 KiB values) ran package `8a6bbe55`, with the same engine and benchmark
   sources as the scaling fleets; attempts, unfinished cases and diagnostic rows
   are left out.

## Page limit

No page limit applies until a conference is named. `\smallfiguresfalse` in
`main.tex` (or `\def\dropsmallfigures{}` on the command line) drops the
in-capsule and after-write figures; the text states their results.

## Diagrams

The protocol and architecture diagrams are Mermaid sources in `mermaid/`,
rendered to vector PDF with Mermaid CLI 12.2.0 and the system Chrome
(`mermaid/puppeteer.json`):

    mmdc -i mermaid/architecture.mmd -o figures/architecture.pdf \
        -c mermaid/mermaid.json -p mermaid/puppeteer.json
    for n in write-path read-path recovery relocation; do
        mmdc -i mermaid/$n.mmd -o figures/$n.pdf \
            -c mermaid/mermaid-chain.json -p mermaid/puppeteer.json
    done

`mmdc` comes from `npx -p @mermaid-js/mermaid-cli@12.2.0 mmdc`. The chain
diagrams use a larger font and narrower spacing, so their text stays near 7 pt
at the text width.

## Experiment versions

| Experiment | Engine revision | Other |
|---|---|---|
| Point reads, writes, mixes, batches, reads after writes | `69cf3e5c` (both configurations) | standard system allocator |
| In-capsule writes | `12ad8173` | standard system allocator |
| Sui restore | `8ae9d54d` (both configurations) | Sui `43081fcdf6`, jemalloc |
| Throughput over owners and I/O queues | `cd601303` (`1c92af72` and `8a6bbe55` hold the same engine sources) | standard system allocator, 16 KiB in-capsule size |

The mechanism descriptions and diagrams were checked against the main line
`w4/e2a-measurement` at `70179a897`.
