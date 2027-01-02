# Sui full node soak on the distributed store

Desktop = coordinator (node), spark-lan and gx10 = one storage process each (RDMA).
Distributed: `store/perpetual` and `checkpoints`; everything else stays local.
Background: `checkpoint-work/research/SUI-SOAK-PLAN-2027-01-01.md`.

```bash
./start.sh --check   # conditions only
./start.sh           # storage nodes, snapshot restore (first time), node, watcher
./status.sh
./kill-test.sh 1..5  # one a day, only once caught up; 1 restart, 2 pause storage 30 s,
                     # 3 kill storage, 4 kill node, 5 data link down 3 min
./stop.sh            # keeps all data and logs
```

Settings: `soak.env`. Evidence: `$OUT` (`samples.jsonl`, `alarms.log`, `events.log`, node and
storage logs copied every minute, `evidence-*/` before every restart).

## Must be true before the start

1. `$BIN` has `sui-node`, `sui-tool` (`--features sharded-wal`), `arm/tidehunter-storage-node`
   and `MANIFEST`, built from one pair: `SUI_REV` and the engine commit it pins.
2. The build's protocol version covers the network's (147 on 2 January 2027). Mainnet's
   next upgrade needs `releases/sui-v1.87.0-release` (149), which needs the engine's
   `rustls = "=0.23.31"` relaxed and the pin moved.
3. The kill test of the final binaries passed (`checkpoint-work/research/sui-prefix-wait-ab`).
4. Coordinator directory: 120 GiB floor + 150 GB free. NVMe had 175 GB free on 2 January
   (not enough); `/mnt/storage` (SATA) had 1.3 TB.
5. Each Spark: 150 GB floor + 250 GB free (about 590 and 650 GB free on 2 January).
6. 48 GiB of desktop memory available for the restore (`RESTORE_MEMORY` + 8), 32 GiB after it.
7. `genesis.blob` of the network in `$BIN`; `nvme-rdma` on the desktop, `nvmet` on the
   Sparks, the images of `soak.env`, UDP 8084 free.
8. Desktop and Sparks are not used for measurements for the days of the soak.

The first start downloads about 150 GB (formal snapshot, free bucket); state sync then at most
about 30 GB a day.

## Disk per day

| Where | Need |
|---|---|
| Sparks, both together | restore about 250 GB; new log at most 120 GB a day before relocation (full checkpoints, 347 KB at 4.1/s), so at most 60 GB per host and day. One relocation pass an epoch (about daily) frees the dead part. |
| Coordinator directory | restore about 110 GB; growth not measured (`db_gib` in the samples; the kit assumes under 30 GB over the soak) |
| `$OUT` | samples about 2 MB a day; the logs depend on the warnings |

The watcher stops everything 10 GB above a floor.

## Alarms

STOP (evidence, then `stop.sh`): wrong or missing value (fork, digest mismatch, CRC,
inconsistent state), open refused for lost writes, panic or dead node outside a kill test,
new `Bad page|BUG:|Oops|general protection`, desktop under 130 GiB, a Spark under 160 GB,
under 8 GiB of memory, lag over 1 h and growing for 30 min after the first catch-up.
WARN: no checkpoint for 10 min, network protocol above the build's, no public tip, threads or
fds of a storage node up by half in 12 h, other error lines.
Set `ALARM_CMD` to be told.

## What to expect after a fault

The node restarts from its stores after a kill (faults 1, 2, 4). A storage node that was
killed (3) or cut off (5) stops the database until it is back; if returned writes could not be
written out, the next open is refused. A refused open, or a node that finds executed outputs
missing, is not repaired by hand during the soak: keep the evidence, move `$DB` and the
storage `node` directories away, and `./start.sh` restores a new snapshot.
Opening takes about 0.5 s longer per 100 WAL files.

## To decide (user)

1. Coordinator directory: free about 100 GB more on the desktop NVMe, or use `/mnt/storage`
   (`DB=/mnt/storage/sui-soak/db`; index reads at SATA speed).
2. Start now with the protocol 147 build, ending at mainnet's upgrade, or first do the
   `rustls` change and v1.87.
3. Give the desktop and both Sparks to the soak for at least 4 days, including the link-down
   fault on a Spark's data link.
