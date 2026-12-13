# Live stdin/stdout streaming (T3.2)

`croc stream` sends stdin without a temporary file. `croc stream CODE` receives
authenticated data directly on stdout. The input length is unknown until EOF.
Status, invitation codes and stream errors go to stderr. Both peers need a build
containing T3.2; the browser client and ordinary file receive mode cannot join.

## Build and regression checks

Run these commands yourself from the repository root in PowerShell with the Go
version required by `go.mod` available on PATH:

```powershell
go build -o .\croc-t32.exe .
go test ./src/stream -count=1
go test ./src/croc -run 'QUIC|Transport|Staged|StreamingFileInfoWire' -count=1
go test ./src/cli ./src/message -count=1
```

With CGO and a supported C compiler configured, also run:

```powershell
go test -race ./src/stream -count=1
go test -race ./src/croc -run 'QUIC|Transport|Staged|Streaming' -count=1
```

The selected existing tests check the codec, metadata and transport regressions.
They do not replace the live CLI checks below. Run `go test ./...` on the shared
integration branch; report existing platform failures separately from live errors.

## Local relay and byte-for-byte check

For binary pipes/redirection on Windows, run the examples below in **Command
Prompt (`cmd.exe`)**. Open three terminals and enter this directory in each:

```cmd
cd /d "D:\Year 4\LTM\croc"
```

Terminal 1: start a local relay (the second port carries the live data):

```cmd
croc-t32.exe relay --host 127.0.0.1 --ports 9009,9010
```

Terminal 2: start the receiver before the sender:

```cmd
croc-t32.exe --relay 127.0.0.1:9009 stream 1234-live-code > received.bin 2> receiver.log
echo %ERRORLEVEL%
```

Terminal 3: stream any existing binary file as stdin:

```cmd
croc-t32.exe --relay 127.0.0.1:9009 stream --code 1234-live-code --transport relay < sample.bin 2> sender.log
echo %ERRORLEVEL%
```

Both processes should exit with code 0. In PowerShell compare SHA-256 values:

```powershell
Get-FileHash .\sample.bin -Algorithm SHA256
Get-FileHash .\received.bin -Algorithm SHA256
```

The receiver's file must contain only input bytes, including for empty input.
Inspect the logs for errors and check that no `croc-stdin-*` staging files were
created. Use a new code or wait for relay room cleanup before repeating a run.

## Incremental-delivery check

Keep the relay running. Start this receiver in Command Prompt:

```cmd
croc-t32.exe --relay 127.0.0.1:9009 stream 1234-live-timing
```

In another Command Prompt, use Python to leave the source open for 20 seconds:

```cmd
python -u -c "import time; print('first', flush=True); time.sleep(20); print('last', flush=True)" | croc-t32.exe --relay 127.0.0.1:9009 stream --code 1234-live-timing --transport relay
```

`first` must appear at the receiver while the sender is still running; `last`
arrives later. After the sender reaches EOF, both peers should exit normally.
This verifies incremental delivery, not the video end-to-end latency target.

## Video demo over LAN

The examples assume `sample.mp4` contains H.264/AAC media suitable for MPEG-TS,
and FFmpeg/ffplay are installed. Start the receiver first:

```cmd
croc-t32.exe --relay 127.0.0.1:9009 stream 1234-live-video | ffplay -fflags nobuffer -flags low_delay -framedrop -f mpegts -
```

Start the sender:

```cmd
ffmpeg -re -i sample.mp4 -c copy -f mpegts - | croc-t32.exe --relay 127.0.0.1:9009 stream --code 1234-live-video --transport auto
```

For two machines, replace `127.0.0.1` in both commands with the relay machine's
LAN IP and bind that relay with `--host 0.0.0.0`. Allow its two TCP relay ports
and the sender's UDP traffic for direct QUIC in the test network. Add `--debug`
before `stream` to inspect transport selection on stderr. `auto` tries QUIC and
can fall back to relay before sending live payload. Use `--transport quic` at
the sender to require QUIC, or `--transport relay` to force TCP. The receiver
always follows the sender and does not accept a forced transport.

For the under-2-second LAN target, measure a source clock/event against the
decoded picture, controlling encoder keyframe interval and player buffering.
Playing an existing file successfully does not establish that latency target.

## Code input and confirmation

Without a code, a sender generates one and prints a `croc stream CODE` invitation
on stderr. The code may also come from `CROC_SECRET`. For example in Command Prompt:

```cmd
set CROC_SECRET=1234-live-code
croc-t32.exe --relay 127.0.0.1:9009 stream --receive > received.bin
```

Use `--receive` with an environment/flag code to select receiving; without a
positional code or `--receive`, the command sends stdin. Unlike the ordinary
file command, live commands never prompt for a code on stdin. If either peer
requests `--confirm`, compare the SAS words at both ends; the confirmation reads
the controlling terminal (`/dev/tty` or `CONIN$`) and never consumes video input.
A headless peer without a terminal refuses required confirmation.

## Failure checks and acceptance

| Check | Expected result |
| --- | --- |
| Receiver uses ordinary `croc CODE`, or peer lacks T3.2 | Clear incompatibility error; no file/live mode confusion |
| Empty stdin | Valid FIN, zero bytes and successful completion at both peers |
| Ctrl-C while waiting, transmitting or awaiting EOF | Process stops; I/O and connections close |
| Receiver/player exits early | Sender reports failure; input is not replayed |
| Network/control connection drops during transmission | Failure at both peers; an already-played prefix may remain |
| UDP blocked in a controlled test network, sender uses `auto` | Relay fallback succeeds before live payload begins |
| Sender requires `quic` while UDP is blocked | Transport error, following the existing strict QUIC policy |
| Wrong code / malformed control / missing FIN | Failure, never successful completion |
| Invalid stream command, such as `stream --receive` without a code | Nonzero exit; diagnostics on stderr and no payload on stdout |

Repeat byte-for-byte and video checks for relay and QUIC. Review memory usage
with a long source: memory must not grow with the total transmitted length.
T3.2 has one ordered data connection, bounded copy buffers and no file resume.
`derp`, `--local`, `--ask`, ZIP and QR/browser modes are outside this live path.
Check that ordinary file send/receive and its existing resume behavior still
work after integration. Record the commands, selected transport, byte/hash
results and measured LAN latency for the project report.
