# QUIC vs TCP relay: benchmark results

- Run: 2026-12-13T21:04:31 → 2026-12-13T22:11:12, croc commit `52ae3569`
- Host: Windows-10-10.0.26300-SP0, 8 CPUs; Docker 27.4.0 on Docker Desktop (kernel 5.15.167.4-microsoft-standard-WSL2, 8 CPUs, 1.4 GiB)
- Link: bottleneck 100mbit per direction, RTT 20,100 ms, loss 0,1,3,5 % in each direction (netimpair)
- File runs: 20M random data, 3 repetitions per point, median reported
- Stream runs: 10.0 s of 40 ms writes; --play runs: 20M file, 1 repetition(s)

## File transfer (`croc send --transport X`)

| RTT ms | loss % | TCP relay Throughput Mbit/s | QUIC Throughput Mbit/s | TCP relay Time s | QUIC Time s | runs ok |
|---|---|---|---|---|---|---|
| 20 | 0 | 72.41 | 72.66 | 2.21 | 2.2 | 3/3 3/3 |
| 20 | 1 | 18.64 | 8.87 | 8.58 | 18.04 | 3/3 3/3 |
| 20 | 3 | 10.11 | 4.37 | 15.83 | 36.6 | 3/3 3/3 |
| 20 | 5 | 6.45 | 3.38 | 24.79 | 47.39 | 3/3 3/3 |
| 100 | 0 | 46.18 | 45.98 | 3.46 | 3.48 | 3/3 3/3 |
| 100 | 1 | 5.35 | 1.87 | 29.93 | 85.73 | 3/3 3/3 |
| 100 | 3 | 2.59 | 1.01 | 61.86 | 158.94 | 3/3 3/3 |
| 100 | 5 | 1.76 | 0.73 | 90.77 | 220.09 | 3/3 3/3 |

## Live stream (`croc stream`)

| RTT ms | loss % | TCP relay TTFB ms | QUIC TTFB ms | TCP relay p50 latency ms | QUIC p50 latency ms | TCP relay p95 latency ms | QUIC p95 latency ms | TCP relay stalls | QUIC stalls | runs ok |
|---|---|---|---|---|---|---|---|---|---|---|
| 20 | 0 | 377.9 | 369.4 | 10.9 | 11.5 | 11.8 | 12.1 | 0 | 1 | 3/3 3/3 |
| 20 | 1 | 460.8 | 356.7 | 10.9 | 11.4 | 12.5 | 12.1 | 0 | 0 | 3/3 3/3 |
| 20 | 3 | 451.2 | 375 | 10.9 | 11.4 | 12.1 | 17.3 | 0 | 1 | 3/3 3/3 |
| 20 | 5 | 560 | 528.1 | 11 | 11.4 | 225.9 | 33.3 | 3 | 1 | 3/3 3/3 |
| 100 | 0 | 1138.9 | 1100.8 | 51.4 | 51.5 | 51.9 | 52 | 0 | 0 | 3/3 3/3 |
| 100 | 1 | 1328.7 | 1212.8 | 51.5 | 51.5 | 113 | 52.4 | 2 | 2 | 3/3 3/3 |
| 100 | 3 | 3357.2 | 1359.6 | 51.6 | 51.6 | 153.3 | 153.3 | 6 | 7 | 3/3 3/3 |
| 100 | 5 | 1324.9 | 1666.4 | 73.2 | 51.7 | 305.2 | 194.3 | 11 | 11 | 3/3 3/3 |

## Receive and play (`croc receive --play`)

| RTT ms | loss % | TCP relay first 1 MiB ms | QUIC first 1 MiB ms | TCP relay seek ms | QUIC seek ms | TCP relay full transfer s | QUIC full transfer s | runs ok |
|---|---|---|---|---|---|---|---|---|
| 20 | 0 | 486.3 | 455.5 | 509.9 | 213.5 | 2.09 | 2.09 | 1/1 1/1 |
| 20 | 1 | 755.5 | 611.8 | 889.2 | 1224.7 | 7.28 | 19.86 | 1/1 1/1 |
| 20 | 3 | 2027.8 | 1545 | 2958.1 | 2177.4 | 17.21 | 36.25 | 1/1 1/1 |
| 20 | 5 | 1725.8 | 3145.5 | 2994.8 | 2815.2 | 23.38 | 46.74 | 1/1 1/1 |
| 100 | 0 | 1489.6 | 1449.8 | 657.9 | 231.8 | 3.26 | 3.25 | 1/1 1/1 |
| 100 | 1 | 2596 | 3173.1 | 6157.4 | 4964.5 | 32.51 | 87.71 | 1/1 1/1 |
| 100 | 3 | 3675.5 | 9506.9 | 14944.7 | 9767.3 | 68.33 | 163.86 | 1/1 1/1 |
| 100 | 5 | 4594 | 11221.3 | 18494.6 | 13359.2 | 96.97 | 212.1 | 1/1 1/1 |

## Charts

![File transfer throughput](charts/file_throughput.svg)
![File transfer time](charts/file_duration.svg)
![croc stream: time to first byte](charts/stream_ttff.svg)
![croc stream: p95 end-to-end latency](charts/stream_latency_p95.svg)
![receive --play: time to first 1 MiB](charts/play_ttff.svg)
![receive --play: seek to 50% (1 MiB)](charts/play_seek.svg)

## Connection count and resource use (`resources.py`)

Why is QUIC slower than the TCP relay under loss? By default the TCP relay
opens 4 parallel TCP data connections, each with its own congestion window, while
QUIC carries its 4 streams on a single connection with one congestion
controller. To isolate that, a second experiment adds `relay1`: the TCP relay
with `--no-multi` (1 data connection). It also measures resource use.

- Run: 2026-12-19T00:42 → 01:05, same croc binary as above (image built from
  `52ae3569`; later commits only change comments and docs), same topology and
  netimpair link, 100mbit per direction
- 20M random file, 3 repetitions per point, median reported; 45/45 runs ok with
  matching SHA-256
- Data: [`../resources/raw.csv`](../resources/raw.csv),
  [`../resources/summary.csv`](../resources/summary.csv),
  [`../resources/env.json`](../resources/env.json). Reproduce with
  `python scripts/bench/resources.py --out scripts/bench/results/resources`
- TCP data connections are counted from the sender's `--debug` log: 4 for
  `relay`, 1 for `relay1`, 0 for `quic`

### Throughput: 4 TCP vs 1 TCP vs QUIC

| RTT ms | loss % | TCP relay ×4 Mbit/s | TCP relay ×1 Mbit/s | QUIC ×1 Mbit/s | QUIC / TCP ×1 |
|---|---|---|---|---|---|
| 20 | 0 | 71.77 | 73.97 | 75.92 | 1.03 |
| 20 | 1 | 21.19 | 6.29 | 8.17 | 1.30 |
| 20 | 3 | 10.60 | 2.68 | 4.36 | 1.63 |
| 100 | 0 | 43.76 | 42.40 | 45.44 | 1.07 |
| 100 | 1 | 4.94 | 1.31 | 1.80 | 1.37 |

With no loss all three reach the same speed, so neither the link nor the relay
is the bottleneck. Under loss, a single TCP connection is **slower** than QUIC,
by 1.3–1.6×. The gap in the first table comes from the number of connections,
4 versus 1. QUIC is not inherently slower than TCP, and the relay is not the
cause either. The single-flow figures match the Mathis estimate
`MSS/RTT · 1.22/√p`: 6.5 Mbit/s at 20 ms / 1 % and 1.4 Mbit/s at 100 ms / 1 %.

### CPU and memory

CPU is the croc process's user+sys time (`busybox time -v`) for sender and
receiver. For the relay container it is the cgroup `cpuacct.usage` delta.
Relay traffic is the relay container's eth0 byte count. Peak CPU % comes from
`docker stats` (100 % = one core), sampled about once a second.

| RTT / loss | transport | sender CPU s | receiver CPU s | relay CPU s | data through relay MiB (in / out) | sender peak RSS MiB | receiver peak RSS MiB | peak CPU % sender / receiver / relay |
|---|---|---|---|---|---|---|---|---|
| 20 / 0 | TCP ×4 | 0.07 | 0.23 | 0.29 | 20.19 / 19.61 | 26.7 | 25.9 | 5 / 12 / 14 |
| 20 / 0 | TCP ×1 | 0.08 | 0.22 | 0.31 | 20.17 / 19.55 | 25.9 | 26.2 | 7 / 13 / 15 |
| 20 / 0 | QUIC | 0.48 | 0.55 | 0.03 | 0.01 / 0.01 | 31.5 | 28.1 | 26 / 29 / 1 |
| 20 / 1 | TCP ×4 | 0.14 | 0.53 | 0.57 | 20.26 / 19.75 | 27.2 | 26.0 | 9 / 16 / 13 |
| 20 / 1 | TCP ×1 | 0.14 | 1.07 | 0.83 | 20.21 / 19.65 | 23.8 | 23.6 | 5 / 8 / 6 |
| 20 / 1 | QUIC | 1.99 | 2.07 | 0.04 | 0.01 / 0.01 | 28.6 | 27.4 | 28 / 21 / 2 |
| 20 / 3 | TCP ×4 | 0.19 | 0.76 | 0.75 | 20.27 / 19.80 | 25.9 | 26.7 | 5 / 9 / 9 |
| 20 / 3 | TCP ×1 | 0.49 | 2.06 | 1.28 | 20.28 / 19.81 | 24.1 | 23.4 | 7 / 10 / 4 |
| 20 / 3 | QUIC | 2.28 | 2.71 | 0.04 | 0.01 / 0.01 | 28.4 | 26.6 | 18 / 14 / 3 |
| 100 / 0 | TCP ×4 | 0.16 | 0.34 | 0.35 | 20.21 / 19.72 | 26.6 | 26.1 | 9 / 11 / 16 |
| 100 / 0 | TCP ×1 | 0.08 | 0.28 | 0.28 | 20.17 / 19.58 | 26.2 | 25.7 | 4 / 12 / 13 |
| 100 / 0 | QUIC | 0.60 | 0.62 | 0.06 | 0.01 / 0.01 | 37.3 | 29.3 | 26 / 29 / 5 |
| 100 / 1 | TCP ×4 | 0.25 | 1.33 | 1.01 | 20.24 / 19.80 | 23.9 | 25.6 | 6 / 12 / 7 |
| 100 / 1 | TCP ×1 | 0.62 | 3.47 | 1.60 | 20.26 / 19.75 | 24.4 | 23.4 | 8 / 10 / 6 |
| 100 / 1 | QUIC | 3.97 | 4.99 | 0.04 | 0.01 / 0.01 | 28.1 | 26.0 | 27 / 12 / 4 |

- **Relay:** in TCP mode every byte of the file passes through the relay, in
  and out (≈ 20 MiB each way for a 20 MB file), and it spends 0.3–1.6 s of CPU.
  With QUIC the relay only carries the PAKE handshake and the `QUICOffer`:
  about 10 KiB and 0.03–0.06 s of CPU, roughly 6–40× less CPU and about
  2000× less traffic.
- **Sender and receiver:** QUIC costs more CPU. On a clean link the two
  endpoints together use 1.03–1.22 s for 20 MB, against 0.30–0.50 s for TCP,
  about 2.5–3.5×. The cost grows with loss (up to 9 s at 100 ms / 1 %). quic-go runs
  the whole transport in user space: packetization, ACK and loss handling, and
  per-packet TLS 1.3 AEAD on top of croc's own AES-GCM. Kernel TCP does that
  work with offloads.
- **Memory:** peak RSS of the croc process is up to 11 MiB higher with QUIC,
  mostly on the sender (26–37 MiB against 23–27 MiB).
- **Whole system:** on a clean link the total CPU of all three machines is
  about 1.06 s for QUIC against 0.59 s for TCP. QUIC does not save CPU
  overall. It moves the work from the shared relay to the two peers that
  use the transfer.

Caveats: a single host (Docker Desktop, WSL2), uniform random loss, 3
repetitions. CPU times at the 0.1 s level are near the measurement
resolution. `docker stats` memory for the long-lived relay container includes
page cache and drifts between runs, so it is not reported. Peak CPU % from 1 s
samples is indicative only.
