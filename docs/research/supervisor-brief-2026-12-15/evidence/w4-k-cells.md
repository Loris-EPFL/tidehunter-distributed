# W4-K distributed cells (P default; first 10 cells seal df5fd924, rest seal 9a577802)
| cell | status | op | ops/s | p50 µs | p99 µs | p999 µs | errors |
|---|---|---|---|---|---|---|---|
| CB4K-many64-4k-base-r0 4096B native c8 P r0 | completed | get_many | 7,928 | 979.8 | 1651.9 | 6056.7 | 0 |
| CB4K-many64-4k-ioq4-r0 4096B native c8 P r0 | completed | get_many | 14,868 | 459.8 | 1071.9 | 1611.6 | 0 |
| CB4K-many64-4k-lanes8-r0 4096B native c8 P r0 | completed | get_many | 7,651 | 1026.2 | 1684.6 | 3520.0 | 0 |
| CB4K-many8-1k-r0 1024B native c8 P r0 | completed | get_many | 55,466 | 116.2 | 743.6 | 1557.7 | 0 |
| CB4K-mixed-scalar-many-r0 1024B native c8 P r0 | completed | get_many | 8,239 | 705.9 | 2400.4 | 4000.4 | 0 |
| CB4K-mixed-scalar-many-r0 1024B native c8 P r0 | completed | read | 8,232 | 121.6 | 671.2 | 1117.8 | 0 |
| CB4K-put1k-c36-p-r0 1024B native c36 P r0 | completed | put | 197,269 | 166.9 | 395.1 | 663.7 | 0 |
| CB4K-put64-c36-d-r0 64B native c36 D r0 | completed | put | 97,932 | 220.9 | 1235.9 | 1617.2 | 0 |
| CB4K-put64-c36-p-r0 64B native c36 P r0 | completed | put | 202,708 | 157.6 | 470.3 | 1066.8 | 0 |
| CB4K-put64-c8-d-r0 64B native c8 D r0 | completed | put | 101,240 | 73.3 | 127.8 | 242.6 | 0 |
| CB4K-put64-c8-p-r0 64B native c8 P r0 | completed | put | 131,157 | 54.5 | 105.6 | 220.1 | 0 |
| CB4K-read1k-c8-cold-on-r0 1024B native c8 P r0 | failed | read | 89,310 | 105.7 | 154.1 | 208.4 | 0 |
| CB4K-put128-c8-r0 128B native c8 P r0 | completed | put | 129,599 | 55.3 | 104.0 | 240.0 | 0 |
| CB4K-put1k-c16-o1-r0 1024B native c16 P r0 | completed | put | 102,233 | 148.0 | 219.6 | 392.9 | 0 |
| CB4K-put1k-c16-o5-r0 1024B native c16 P r0 | completed | put | 185,428 | 76.9 | 178.8 | 285.8 | 0 |
| CB4K-put64-c8-r0 64B native c8 P r0 | completed | put | 129,198 | 55.4 | 107.3 | 220.3 | 0 |
| CB4K-put64k-c8-r0 65536B native c8 P r0 | completed | put | 38,143 | 155.0 | 252.2 | 572.9 | 0 |
| CB4K-read128-c8-r0 128B native c8 P r0 | completed | read | 162,224 | 38.1 | 125.0 | 147.6 | 0 |
| CB4K-read1k-c1-hot-off-r0 1024B native c1 P r0 | completed | read | 11,814 | 101.4 | 127.4 | 169.5 | 0 |
| CB4K-read1k-c1-hot-on-r0 1024B native c1 P r0 | completed | read | 12,051 | 103.6 | 129.6 | 162.3 | 0 |
| CB4K-read1k-c16-o1-r0 1024B native c16 P r0 | completed | read | 143,827 | 108.3 | 125.0 | 136.7 | 0 |
| CB4K-read1k-c16-o5-r0 1024B native c16 P r0 | completed | read | 311,502 | 46.8 | 72.1 | 89.5 | 0 |
| CB4K-read1k-c8-cold-off-r0 1024B native c8 P r0 | completed | read | 85,600 | 105.7 | 166.3 | 206.4 | 0 |
| CB4K-read1k-c8-cold-on-r0 1024B native c8 P r0 | completed | read | 94,809 | 102.9 | 136.1 | 220.5 | 0 |
| CB4K-read1k-c8-hot-off-r0 1024B native c8 P r0 | completed | read | 98,530 | 98.3 | 130.1 | 177.3 | 0 |
| CB4K-read1k-c8-hot-on-r0 1024B native c8 P r0 | completed | read | 102,044 | 99.4 | 131.7 | 170.0 | 0 |
| CB4K-read64-c8-r0 64B native c8 P r0 | completed | read | 98,248 | 98.6 | 128.6 | 143.9 | 0 |
| CB4K-read64k-c8-r0 65536B native c8 P r0 | completed | read | 131,097 | 54.9 | 75.2 | 88.6 | 0 |
