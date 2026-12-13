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
