# Testing

## Transfer Update Checks

Send- and receive-side release checks are normally cached for 24 hours. Set
`CROC_DO_CHECK=1` to bypass a fresh cache, wait for a release request before the
transfer starts, and report whether a newer release is available:

```bash
CROC_DO_CHECK=1 croc send file.txt
```

The override waits up to two seconds for the request and reports when the current
version is already latest or when the check is unavailable. It does not display
a notice under `--quiet` or turn update-check failures into errors.

Set `CROC_DO_CHECK=0` to skip the check entirely. Croc then makes no release
request, neither reads nor writes `version-check.json`, and shows no update
notice:

```bash
CROC_DO_CHECK=0 croc send file.txt
```

`--no-update-check` and `CROC_NO_UPDATE_CHECK=1` also skip it, and `--remember` on
a regular send or receive keeps that setting. `CROC_DO_CHECK=1` forces a check over
any of them.

`croc update --check` is unaffected.

## Local Reconnect Interruptions

Use three terminals to run a local relay, receiver, and sender. From the repository root, build the binary and start a local relay in the first terminal:

```bash
go build -o ./bin/croc && ./bin/croc relay --ports 9009,9010
```

In the second terminal, start the receiver:

```bash
rm -rf croc-big.bin && ./bin/croc --debug --yes --overwrite --relay 127.0.0.1:9009 test-reconnect-code
```

In the third terminal, start the sender:

```bash
./bin/croc --relay 127.0.0.1:9009 --throttleUpload 512K --no-compress send --code test-reconnect-code --no-local --no-multi /tmp/croc-big.bin
```

While the transfer is running, interrupt one active socket.

For a data-channel drop:

```bash
sudo ss -K dst 127.0.0.1 dport = :9010
```

For a control-channel drop:

```bash
sudo ss -K dst 127.0.0.1 dport = :9009
```

If no connection is killed, inspect the active croc sockets and adjust the port:

```bash
sudo ss -tnp | grep croc
```

## QUIC and TCP Relay Under Loss and Delay

`scripts/bench` measures `croc send`, `croc stream` and `croc receive --play`
over the TCP relay and over QUIC on an impaired link, and writes CSV files. It
needs only Go, Docker and Python 3 (standard library), and runs the same way on
Windows (Docker Desktop), macOS and Linux.

### Topology

```text
            net A 172.31.71.0/24          net B 172.31.72.0/24
  sender .10 ──── .254 router .254 ──── relay .10 (croc relay)
                   (netimpair)     └─── receiver .20
```

Every packet between the two networks crosses the router, so the TCP relay path
(sender → relay) and the direct QUIC path (sender ↔ receiver) cross the same
impaired link exactly once. The relay and receiver share net B without
impairment.

The router runs `netimpair` (`scripts/bench/tools/netimpair`) instead of
`tc netem`: the Docker Desktop (WSL2) kernel has neither `sch_netem` nor
NFQUEUE. The router sends every forwarded packet into a TUN device by policy
routing. `netimpair` drops each packet independently with the configured
probability, serialises the rest at the bottleneck rate, holds them for the
one-way delay and writes them back, and the kernel forwards them on. Loss and
delay apply in both directions, so `-delay 10ms` gives a 20 ms RTT. Its
counters (received, lost, queue overflow, largest packet) are printed on
`SIGUSR1`:

```bash
docker exec crocbench-router sh -c 'kill -USR1 $(pidof netimpair); tail -2 /tmp/netimpair.log'
```

The largest packet is 1500 bytes for both protocols: the TUN device gets
segmented packets, so a loss rate means the same thing for TCP and QUIC.

### Running

From the repository root, with Docker running:

```bash
python scripts/bench/bench.py --quick                 # smoke test, about 3 minutes
python scripts/bench/bench.py                         # full matrix, about 1 hour
python scripts/bench/report.py scripts/bench/results/<run>
```

`bench.py` cross-compiles croc and the tools for Linux, builds the `croc-bench`
image, creates the networks and containers, and removes them when it finishes
(`--keep` leaves them for inspection). The default matrix is RTT 20 and 100 ms,
loss 0, 1, 3 and 5 % per direction, a 100 Mbit/s bottleneck, and three
repetitions of each file and stream measurement. `--help` lists all options.

Each run writes to `scripts/bench/results/<run>/`:

- `raw.csv`: one row per measurement, including failures and their reason.
- `summary.csv`: medians of the successful runs per kind, transport, RTT and loss.
- `env.json`: options, croc commit, host and Docker details, and the RTT that
  `ping` measured through the router for each link setting.
- after `report.py`: `report.md` (tables) and `charts/*.svg`.

### What is measured

| Kind | Commands | Metrics |
|---|---|---|
| `file` | `croc send --transport relay\|quic` → `croc` | time from sender start to receiver exit, throughput, SHA-256 match |
| `stream` | `benchtool gen \| croc stream` → `croc stream \| benchtool recv-stats` | time to first byte, p50/p95 latency of 1316-byte writes every 40 ms, stalls (gaps over 3 intervals) |
| `play` | `croc send` → `croc receive --play` + `benchtool http-probe` | time from sender start until the first 1 MiB is served, time to serve 1 MiB at 50 % (a seek), SHA-256 match |

All containers share one kernel clock, so timestamps taken in different
containers are comparable. Times include connecting to the relay and the PAKE
handshake, as a user would experience them. The `selected` column records the
transport the sender's debug log reports, so a silent fallback is visible.

To reproduce a single link by hand, start the containers with `--keep` and set
the router directly:

```bash
docker exec crocbench-router router.sh 172.31.71.0/24 -delay 50ms -loss 3 -rate 100mbit
docker exec crocbench-sender ping -c 5 172.31.72.20
```

On a Windows host without Docker, the same loss can be produced with
[clumsy](https://jagt.github.io/clumsy/) (filter `udp or tcp`, Drop and Lag),
but the results are then not reproducible from a script.
