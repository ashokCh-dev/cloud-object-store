# Benchmarks

What the redundancy costs, what a failure costs, and what the automatic storage class saves.

**Read the numbers with care.** Everything ran on one computer (16 cores, 25 GB of memory, one disk, WSL 2), so the 6 workers shared one disk and there was no real network. The numbers are good for comparing the options with each other. They do not predict the speed of a real cluster. Uploads vary by about 20% between runs, because every chunk is synced to the same disk.

To repeat them, start with an empty store:

```bash
python bench/bench.py transfer            # with REPAIR_DELAY=60, so repair does not run during the test
python bench/bench.py clients
python bench/bench.py failure             # with REPAIR_DELAY=3
python bench/bench.py report
```

## Speed and disk use

**One client**

| Object size | Storage | Upload | Download | Download, one worker dead | Disk per byte |
|---|---|---|---|---|---|
| 4 KB | 2 copies | 32.0 ms | 3.6 ms | 4.4 ms | 2.01 |
| 4 KB | 3 copies | 27.5 ms | 5.6 ms | 4.2 ms | 3.02 |
| 4 KB | 3+2 coding | 32.6 ms | 3.9 ms | 4.4 ms | 3.02 |
| 1 MB | 2 copies | 25 MB/s | 105 MB/s | 104 MB/s | 2.0 |
| 1 MB | 3 copies | 27 MB/s | 110 MB/s | 130 MB/s | 3.0 |
| 1 MB | 3+2 coding | 23 MB/s | 106 MB/s | 87 MB/s | 3.0 |
| 16 MB | 2 copies | 85 MB/s | 210 MB/s | 222 MB/s | 2.0 |
| 16 MB | 3 copies | 71 MB/s | 200 MB/s | 237 MB/s | 3.0 |
| 16 MB | 3+2 coding | 54 MB/s | 209 MB/s | 164 MB/s | 1.75 |
| 64 MB | 2 copies | 91 MB/s | 206 MB/s | 216 MB/s | 2.0 |
| 64 MB | 3 copies | 74 MB/s | 194 MB/s | 221 MB/s | 3.0 |
| 64 MB | 3+2 coding | 52 MB/s | 216 MB/s | 167 MB/s | 1.69 |

**Many clients, 8 MB objects, total speed**

| Clients | Storage | Upload | Download |
|---|---|---|---|
| 1 | 2 copies | 62 MB/s | 193 MB/s |
| 1 | 3 copies | 49 MB/s | 192 MB/s |
| 1 | 3+2 coding | 48 MB/s | 185 MB/s |
| 4 | 2 copies | 79 MB/s | 166 MB/s |
| 4 | 3 copies | 61 MB/s | 170 MB/s |
| 4 | 3+2 coding | 58 MB/s | 174 MB/s |
| 16 | 2 copies | 67 MB/s | 113 MB/s |
| 16 | 3 copies | 47 MB/s | 131 MB/s |
| 16 | 3+2 coding | 51 MB/s | 132 MB/s |
| 64 | 2 copies | 60 MB/s | 148 MB/s |
| 64 | 3 copies | 50 MB/s | 154 MB/s |
| 64 | 3+2 coding | 50 MB/s | 141 MB/s |

**Losing one of the workers, 256 MB of data**

| Storage | Disk used | Blocks lost | Noticed after | Repair took | Blocks read per lost block |
|---|---|---|---|---|---|
| 2 copies | 512 MB | 85 | 10.2 s | 1.8 s | 1.12 |
| 3+2 coding | 432 MB | 72 | 13.1 s | 2.9 s | 3.0 |
| 3 copies | 768 MB | 128 | 9.1 s | 5.8 s | 1.0 |

What this shows:

- **Coding saves disk only for large objects.** 3+2 needs 1.69 bytes per byte at 64 MB, but 3.0 at 1 MB or less, where three blocks protect a single block of data. This is why `auto` never codes objects under 1 MB.
- **It is safer as well.** It survives two lost workers, like 3 copies, with 44% less disk.
- **Uploads pay for it:** about 40% slower than 2 copies for large objects, from computing the parity and writing more blocks.
- **Downloads do not, while all workers are up:** the data chunks are stored as they are. With a dead worker, missing chunks have to be computed, and large downloads are about 23% slower.
- **Repair reads three times as much** per lost block, as the theory says for 3+2.
- **Downloads during repair suffer.** With repair running at the same time, coded 64 MB downloads fell to 43 MB/s.
- **More clients do not add speed.** One controller process is the limit: downloads reach 110 to 190 MB/s in total, however many clients there are. With 64 clients at once, nothing fails.

"Noticed after" is the heartbeat timeout of 10 s, give or take the interval between heartbeats and checks.

## Many chunks

`bench/scale.py` runs the real repair code on a made-up database with one dead worker. Calls to workers are replaced by short waits. "Blocked" is the longest time the controller could not have answered a request.

| Data chunks | Database | Status page | Looking for work | Blocked, at most | Blocks repaired |
|---|---|---|---|---|---|
| 200,000 (200 GB) | 331 MB | 0.8 s | 0.6 s | 60 ms | 394 per second |
| 1,000,000 (1 TB) | 1.7 GB | 4.4 s | 3.0 s | 273 ms | 340 per second |

This test found a serious problem. The first version compared every damaged chunk with every other one, and with only 50,000 chunks it stopped the whole controller for 2.4 s in every repair pass.

At a million chunks, the status query and the search for work take seconds. They run beside normal requests, but beyond this size they should be replaced by counters that are kept up to date.

## The automatic storage class

**Question:** how much disk does it save to erasure-code objects that nobody reads, and what does that cost?

**Method.** `bench/tiering_sim.py` simulates 90 days with 6,000 objects and about 230,000 reads, using the same rules as the controller. No real access log was available, so the traffic is made up, with three properties known from real systems: a few objects get most of the reads, interest fades with age, and 5% of the objects become popular again later.

**Is the simulation right?** `--replay` plays a small trace on the real cluster, with a day shortened to 4 seconds, and compares every class change with the simulation. All 40 objects changed exactly as predicted (35 changes, 87 reads).

**Fixed classes and the default policy**

| Policy | Disk per byte | Data erasure coded | Reads served from coded data | Changes per 100 objects | Moved per byte uploaded | Read to rebuild everything, per byte |
|---|---|---|---|---|---|---|
| always 2 copies | 2.00 | 0% | 0.0% | 0.0 | 0.0 | 2.0 |
| always 3 copies | 3.00 | 0% | 0.0% | 0.0 | 0.0 | 3.0 |
| always 3+2 coding | 1.70 | 100% | 100.0% | 0.0 | 0.0 | 5.05 |
| automatic, from 2 copies | 1.78 | 73% | 3.8% | 62.0 | 1.85 | 4.23 |
| automatic, from 3 copies | 2.05 | 73% | 3.8% | 62.0 | 1.9 | 4.5 |

Five different random seeds gave the same picture: 1.78 bytes per byte from 2 copies, 2.04 to 2.05 from 3 copies, and 3.4 to 4.0% of reads from coded data.

![Effect of the waiting time before an unread object is erasure coded](tiering.svg)

**Answer:**

- Compared with always keeping **3 copies**, the policy saves **32% of the disk** (2.05 instead of 3.00), while 96% of the reads still find full copies.
- Compared with **2 copies**, it saves only 11% of the disk. The real gain there is safety: 73% of the data survives two lost workers instead of one.
- The price is network and disk traffic. Changing classes moves about 1.9 bytes for every byte uploaded, and rebuilding everything once would read 4.5 bytes per byte instead of 3.
- **Waiting less than 3 days is a bad trade.** Waiting half a day instead of three saves another 6% of the disk, but moves more than six times as much data, because objects are coded while people still read them.
- **3 days would do slightly better than the default of 7** for this traffic: 8% less disk for 13% more movement, although twice as many reads (7.4%) find coded data. The default stays at 7 because the traffic is made up, and waiting too long costs less than waiting too short.
- How many reads count as "hot" matters little between 3 and 10. Reacting to every single read moves four times as much data.

**Limits of this study.** The traffic is synthetic. Failures during the 90 days are not simulated, only what a rebuild would read. The next step is to repeat it with a public trace of a real object store.
