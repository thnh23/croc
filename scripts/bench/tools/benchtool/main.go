// Command benchtool holds the small measurement helpers that the QUIC/TCP
// benchmark runs inside its containers. All containers share one kernel clock,
// so the nanosecond timestamps it records can be compared across containers.
//
//	benchtool time -o FILE -- CMD ARGS...   run CMD, record start/end/exit as JSON
//	benchtool gen [-interval D] [-duration D] [-size N]
//	                                        write timestamped lines to stdout
//	benchtool recv-stats [-interval D] -o FILE
//	                                        read gen lines, record TTFB/latency/stalls
//	benchtool http-probe -log FILE -size N [-chunk N] [-seek F] -o FILE
//	                                        time first chunk and a seek on a --play URL
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: benchtool time|gen|recv-stats|http-probe ...")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "time":
		err = cmdTime(os.Args[2:])
	case "gen":
		err = cmdGen(os.Args[2:])
	case "recv-stats":
		err = cmdRecvStats(os.Args[2:])
	case "http-probe":
		err = cmdHTTPProbe(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		var exitErr *exitCode
		if errors.As(err, &exitErr) {
			os.Exit(int(*exitErr))
		}
		fmt.Fprintln(os.Stderr, "benchtool:", err)
		os.Exit(1)
	}
}

type exitCode int

func (e *exitCode) Error() string { return fmt.Sprintf("exit %d", int(*e)) }

func writeJSON(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func cmdTime(args []string) error {
	fs := flag.NewFlagSet("time", flag.ExitOnError)
	out := fs.String("o", "", "JSON output file")
	fs.Parse(args)
	if *out == "" || fs.NArg() == 0 {
		return errors.New("time: need -o FILE -- CMD")
	}
	cmd := exec.Command(fs.Arg(0), fs.Args()[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	start := time.Now()
	runErr := cmd.Run()
	end := time.Now()
	code := 0
	if runErr != nil {
		code = -1
		var ee *exec.ExitError
		if errors.As(runErr, &ee) {
			code = ee.ExitCode()
		}
	}
	if err := writeJSON(*out, map[string]any{"start_ns": start.UnixNano(), "end_ns": end.UnixNano(), "exit": code}); err != nil {
		return err
	}
	if code != 0 {
		e := exitCode(code)
		return &e
	}
	return nil
}

// cmdGen writes one line per interval: "<unix ns> <padding>\n". Each line is a
// separate write so the stream sender sees it immediately.
func cmdGen(args []string) error {
	fs := flag.NewFlagSet("gen", flag.ExitOnError)
	interval := fs.Duration("interval", 40*time.Millisecond, "time between lines")
	duration := fs.Duration("duration", 15*time.Second, "total time to generate")
	size := fs.Int("size", 1316, "bytes per line, including the newline (1316 = 7 MPEG-TS packets)")
	fs.Parse(args)
	pad := strings.Repeat("x", max(*size-21, 1))
	start := time.Now()
	for i := 0; ; i++ {
		next := start.Add(time.Duration(i) * *interval)
		if next.Sub(start) > *duration {
			return nil
		}
		time.Sleep(time.Until(next))
		line := fmt.Sprintf("%019d %s\n", time.Now().UnixNano(), pad)
		if _, err := os.Stdout.WriteString(line); err != nil {
			return err
		}
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p / 100 * float64(len(sorted)-1))
	return sorted[idx]
}

// cmdRecvStats reads gen lines. Latency is arrival minus the embedded send
// time. A stall is an inter-arrival gap longer than three intervals, the point
// at which a player with a small buffer would visibly freeze.
func cmdRecvStats(args []string) error {
	fs := flag.NewFlagSet("recv-stats", flag.ExitOnError)
	interval := fs.Duration("interval", 40*time.Millisecond, "interval used by gen")
	out := fs.String("o", "", "JSON output file")
	fs.Parse(args)
	r := bufio.NewReaderSize(os.Stdin, 1<<20)
	var firstByte, firstSend, prevArrival int64
	var latencies []float64
	stalls, lines, bytes := 0, 0, 0
	stallGap := int64(3 * *interval)
	// Lines sent before the connection was up queue behind the handshake; their
	// latency measures setup time, not streaming delay, so the steady-state
	// statistics only use lines sent after the first byte arrived.
	for {
		line, err := r.ReadString('\n')
		now := time.Now().UnixNano()
		if len(line) > 0 && firstByte == 0 {
			firstByte = now
		}
		bytes += len(line)
		if err == nil && len(line) >= 19 {
			sent, perr := strconv.ParseInt(line[:19], 10, 64)
			if perr == nil {
				lines++
				if firstSend == 0 {
					firstSend = sent
				}
				if sent >= firstByte {
					latencies = append(latencies, float64(now-sent)/1e6)
					if prevArrival != 0 && now-prevArrival > stallGap {
						stalls++
					}
				}
				prevArrival = now
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	slices.Sort(latencies)
	res := map[string]any{
		"first_byte_ns": firstByte, "first_send_ns": firstSend, "lines": lines, "bytes": bytes,
		"steady_lines": len(latencies), "stalls": stalls,
		"latency_p50_ms": percentile(latencies, 50), "latency_p95_ms": percentile(latencies, 95),
		"latency_max_ms": percentile(latencies, 100),
	}
	if *out == "" {
		return json.NewEncoder(os.Stdout).Encode(res)
	}
	return writeJSON(*out, res)
}

var playURL = regexp.MustCompile(`Playback URL[^:]*:\s*(http://\S+)`)

func waitForURL(logPath string, deadline time.Time) (string, error) {
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(logPath); err == nil {
			if m := playURL.FindSubmatch(data); m != nil {
				return string(m[1]), nil
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return "", errors.New("no playback URL before timeout")
}

func fetchRange(url string, start, length int64) error {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, start+length-1))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("range %d: status %s", start, resp.Status)
	}
	n, err := io.Copy(io.Discard, resp.Body)
	if err == nil && n != length {
		err = fmt.Errorf("range %d: got %d bytes, want %d", start, n, length)
	}
	return err
}

// cmdHTTPProbe acts like a media player opening a --play URL: it reads the
// first chunk (what a player needs to start), then jumps to -seek of the file
// and reads a chunk there (what a player needs to resume after a seek).
func cmdHTTPProbe(args []string) error {
	fs := flag.NewFlagSet("http-probe", flag.ExitOnError)
	logPath := fs.String("log", "", "receiver stderr log containing the playback URL")
	size := fs.Int64("size", 0, "file size in bytes")
	chunk := fs.Int64("chunk", 1<<20, "bytes to read at each position")
	seek := fs.Float64("seek", 0.5, "seek position as a fraction of the file")
	timeout := fs.Duration("timeout", 120*time.Second, "overall timeout")
	out := fs.String("o", "", "JSON output file")
	fs.Parse(args)
	if *logPath == "" || *size <= 0 || *out == "" {
		return errors.New("http-probe: need -log, -size and -o")
	}
	http.DefaultClient.Timeout = *timeout
	url, err := waitForURL(*logPath, time.Now().Add(*timeout))
	if err != nil {
		return err
	}
	urlSeen := time.Now().UnixNano()
	if err := fetchRange(url, 0, min(*chunk, *size)); err != nil {
		return err
	}
	firstChunk := time.Now().UnixNano()
	seekOffset := int64(float64(*size) * *seek)
	seekLen := min(*chunk, *size-seekOffset)
	seekStart := time.Now().UnixNano()
	if err := fetchRange(url, seekOffset, seekLen); err != nil {
		return err
	}
	seekDone := time.Now().UnixNano()
	return writeJSON(*out, map[string]any{
		"url_seen_ns": urlSeen, "first_chunk_ns": firstChunk,
		"seek_offset": seekOffset, "seek_start_ns": seekStart, "seek_done_ns": seekDone,
	})
}
