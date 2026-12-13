# Receive and play while downloading (T3.3)

`croc receive --play CODE` receives one regular media file and prints an HTTP
URL on `127.0.0.1`. Open that URL in VLC or mpv on the receiving computer. The
receiver keeps serving after download and hash verification until Ctrl+C.
Both peers need this T3.3 build. The sender uses ordinary `croc send`.

## Scope and protocol

- `src/playback` owns HTTP, single byte ranges and chunk availability.
  `src/croc/playback.go` connects it to the encrypted transfer control channel.
  `src/cli/playback.go` registers the `receive` command. T3.2 live stdin/stdout
  continues to use `croc stream` and the separate `src/stream` codec.
- Native peers advertise `playback-range-v1` in PAKE negotiation. A Play receiver
  also advertises `playback-required-v1`; unsupported senders are rejected.
- `recipientready.PlaybackID` is a fresh random 16-byte transfer identity.
  Playback requests exactly one whole file; resume and automatic reconnect are
  disabled for this mode. Use a new output directory. Existing files require
  explicit `--rename` or `--overwrite`; overwrite restarts the file from zero.
- The encrypted control message `chunk-priority` has JSON fields `id` (base64
  identity), `file` (0), `seq` (increasing uint64), `start` and `end` (exclusive
  byte offsets). The sender checks identity, sequence, alignment and bounds.
  A window contains at most 256 chunks (8 MiB at 32 KiB/chunk). The latest window
  replaces pending priority work; already claimed chunks are never sent twice.
  Remaining chunks continue in their ordinary order. In-flight writes are not
  canceled by a seek. Requests are coalesced to at most 20 per second.
- An availability bitmap is published only after a complete chunk WriteAt.
  HTTP GET waits for a missing region and requests priority there; unwritten
  preallocated bytes are never exposed. Duplicate chunks do not advance totals
  or overwrite published data. A short final chunk is allowed.
- HTTP supports GET/HEAD, `Accept-Ranges: bytes`, 200/206/416, inclusive range
  ends, open-ended and suffix ranges. Multiple ranges are ignored and produce
  the full 200 response. `If-Range` falls back to a full response. The endpoint
  uses an unpredictable path and serves only the already opened receive file,
  with at most eight simultaneous readers and 64 KiB buffers.
- The file is checked with its full-file transfer hash before reporting success.
  `xxhash` (default), `md5` and `highway` work; sampled `imohash`/`imohash-v2`,
  directories, archives, symlinks, live streams, stdout and stored transfers do
  not work in Play mode. Maximum file size is 512 GiB (bitmap <=2 MiB per peer).
  The mode uses the relay rendezvous route; `--local` discovery is unsupported.

The startup <3 s and middle-seek <5 s targets require measurements with the
project's 500 MB MP4 on LAN. Codec support, MP4 metadata placement, player
buffering and transfer speed affect those measurements. They are not established
by source review or unit tests. Keep the original sample for acceptance testing;
an optional faststart copy can help diagnose metadata-related startup delays.

## 1. Build and focused checks (run yourself)

Open PowerShell in the repository. Use the Go version specified by `go.mod`.

```powershell
Set-Location 'D:\Year 4\LTM\croc'
go test ./src/playback -count=1
go test ./src/croc -run 'TestPlayback|TestRequestedChunkQueue' -count=1
go test ./src/cli ./src/message ./src/stream -count=1
go build -o .\croc-t33.exe .
```

The new tests cover missing-range waiting, cancellation, HTTP byte contents and
headers, invalid ranges, priority ordering, transfer identity and duplicate
suppression.

`TestPlaybackSendDataContinuesAfterPrioritizedTail` additionally checks the real
encrypted data worker with a single connection, including a short final chunk
requested before earlier chunks, with and without compression. A partial final
ReadAt can return EOF before the queue is empty; it must not stop the worker.

With CGO and a supported C compiler available, also run:

```powershell
go test -race ./src/playback -count=1
go test -race ./src/croc -run 'TestPlayback|TestRequestedChunkQueue' -count=1
```

Use `go test ./...` for integration regression, reporting existing Windows
permission/symlink/Bash/CRLF failures separately. These commands and the demo
below have not been executed by the implementation agent.

## 2. Local relay demo

Build once, then open three PowerShell terminals in the repository. Put a real
video at `D:\Videos\sample.mp4` (adjust this path in your commands).
Global flags such as `--relay`, `--out`, `--yes` precede the command name.

Terminal 1, relay:

```powershell
.\croc-t33.exe relay --host 127.0.0.1 --ports 9009,9010
```

Terminal 2, receiver; create a fresh destination for each run:

```powershell
$playOut = Join-Path $env:TEMP ('croc-play-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $playOut
.\croc-t33.exe --relay 127.0.0.1:9009 --out $playOut --yes receive --play 1234-play-demo
```

Terminal 3, sender:

```powershell
.\croc-t33.exe --relay 127.0.0.1:9009 send --transport relay --hash xxhash --code 1234-play-demo 'D:\Videos\sample.mp4'
```

Copy the printed `http://127.0.0.1:PORT/media/TOKEN` URL into VLC's
**Media > Open Network Stream** (Ctrl+N), or run `mpv 'URL'` in another terminal.
Keep Terminal 2 open even when the sender exits. Seek before download reaches
that part of the file; playback should wait briefly then continue. After the
receiver prints `Download verified`, playback should still work. Press Ctrl+C
only when finished watching; the downloaded file remains on disk.

If transfer finishes too quickly to observe missing data, add the global flag
`--throttleUpload 10m` before `send`. Remove throttling for latency acceptance.
Use a fresh code when repeating the demo.

## 3. Range and final-byte checks

In a fourth PowerShell terminal, paste the URL printed by the receiver:

```powershell
$playUrl = 'http://127.0.0.1:PORT/media/TOKEN'
curl.exe -I $playUrl
curl.exe -D - -H 'Range: bytes=0-1023' $playUrl -o "$env:TEMP\play-first.bin"
curl.exe -D - -H 'Range: bytes=999999999999-' $playUrl -o NUL
```

Expect respectively 200 with the original Content-Length, 206 with
`Content-Range: bytes 0-1023/TOTAL`, and 416 with `bytes */TOTAL`.
While downloading, request a region near the middle that has not arrived yet:

```powershell
$playSize = (Get-Item 'D:\Videos\sample.mp4').Length
$playStart = [long][math]::Floor($playSize / 2)
$playEnd = $playStart + 1048575
curl.exe --max-time 30 -D - -H "Range: bytes=$playStart-$playEnd" $playUrl -o "$env:TEMP\play-middle.bin"
```

This should finish without waiting for all earlier bytes in a large file. Use
`--debug` at the sender to see prioritized byte windows. To check the complete
HTTP output after verification:

```powershell
curl.exe --fail $playUrl -o "$env:TEMP\play-http.mp4"
Get-FileHash 'D:\Videos\sample.mp4' -Algorithm SHA256
Get-FileHash "$env:TEMP\play-http.mp4" -Algorithm SHA256
```

In Terminal 2 after stopping the receiver, also run
`Get-FileHash (Join-Path $playOut 'sample.mp4') -Algorithm SHA256`.
All three SHA-256 digests must match. File length alone does not prove completion
because the destination is preallocated. Also check that Ctrl+C during a waiting
request stops the receiver and that stopping the sender mid-transfer produces
an error without a `Download verified` message.

## 4. LAN acceptance and regression

Use the same T3.3 binary on both machines. Bind the relay to `0.0.0.0`, replace
the relay address on both peers with its LAN IP, and allow the selected TCP relay
ports plus sender UDP for QUIC. The playback URL remains `127.0.0.1` and must be
opened on the receiver. Force `send --transport quic` for the QUIC check; repeat
with `relay` and `auto`. Record the actual negotiated transport.

For the original 500 MB MP4, record time to first displayed frame (<3 s), seek
to the middle while it is still missing and record time to resumed video (<5 s),
then record all final SHA-256 values. State the timing start point, player and
buffer settings with results. Run once with ordinary file receive and repeat
the T3.2 stream demo in `STREAMING_CLI.md` to check both existing modes.

Changes in `src/croc` touch shared receive/control/scheduling code and need B's
integration review before merging. Commit source, tests and this document;
exclude demo media, generated executables, downloaded slices and logs.
