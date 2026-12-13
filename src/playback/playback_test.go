package playback

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestSourceWaitsForPublishedChunk(t *testing.T) {
	s, err := NewSource(bytes.NewReader([]byte("abcdefghij")), 10, 4)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	missing := make(chan int64, 1)
	result := make(chan string, 1)
	go func() {
		buf := make([]byte, 4)
		n, err := s.ReadAtContext(ctx, buf, 4, func(start, end int64) {
			select {
			case missing <- start:
			default:
			}
		})
		if err != nil {
			result <- err.Error()
			return
		}
		result <- string(buf[:n])
	}()
	select {
	case start := <-missing:
		if start != 4 {
			t.Fatalf("priority start %d", start)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case got := <-result:
		t.Fatalf("exposed unwritten bytes: %q", got)
	default:
	}
	if _, err = s.Mark(0, 4); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Mark(4, 4); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-result:
		if got != "efgh" {
			t.Fatalf("read %q", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if fresh, err := s.Mark(4, 4); err != nil || fresh {
		t.Fatalf("duplicate: %v %v", fresh, err)
	}
	if s.Complete() {
		t.Fatal("tail is missing")
	}
	if _, err = s.Mark(8, 2); err != nil {
		t.Fatal(err)
	}
	if !s.Complete() {
		t.Fatal("file not complete")
	}
	if _, err = s.Mark(1, 4); err == nil {
		t.Fatal("accepted unaligned chunk")
	}
	if _, err = s.Mark(8, 1); err == nil {
		t.Fatal("accepted partial tail")
	}
}

func TestSourceCancelAndFailure(t *testing.T) {
	s, err := NewSource(bytes.NewReader([]byte("abcd")), 4, 4)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	_, err = s.ReadAtContext(ctx, make([]byte, 4), 0, func(int64, int64) { cancel() })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	failure := errors.New("transfer disconnected")
	s.Fail(failure)
	_, err = s.ReadAtContext(context.Background(), make([]byte, 4), 0, nil)
	if !errors.Is(err, failure) {
		t.Fatalf("failure: %v", err)
	}
}

func TestHTTPRangesAndMethods(t *testing.T) {
	s, err := NewSource(bytes.NewReader([]byte("abcdefghij")), 10, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, chunk := range []struct {
		off int64
		n   int
	}{{0, 4}, {4, 4}, {8, 2}} {
		if _, err = s.Mark(chunk.off, chunk.n); err != nil {
			t.Fatal(err)
		}
	}
	server, err := Start(context.Background(), s, "sample.mp4", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := &http.Client{Timeout: 3 * time.Second}
	for _, tc := range []struct {
		method, rangeValue, body, contentRange string
		status                                 int
	}{
		{"GET", "", "abcdefghij", "", 200},
		{"GET", "bytes=2-5", "cdef", "bytes 2-5/10", 206},
		{"GET", "bytes=8-", "ij", "bytes 8-9/10", 206},
		{"GET", "bytes=-3", "hij", "bytes 7-9/10", 206},
		{"GET", "bytes=0-999", "abcdefghij", "bytes 0-9/10", 206},
		{"HEAD", "", "", "", 200},
		{"GET", "bytes=10-", "", "bytes */10", 416},
		{"GET", "bytes=7-2", "", "bytes */10", 416},
		{"POST", "", "", "", 405},
		{"GET", "bytes=0-1,8-9", "abcdefghij", "", 200},
	} {
		t.Run(tc.method+tc.rangeValue, func(t *testing.T) {
			r, err := http.NewRequest(tc.method, server.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			r.Header.Set("Range", tc.rangeValue)
			response, err := client.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != tc.status || response.Header.Get("Content-Range") != tc.contentRange {
				t.Fatalf("status/range: %d %q", response.StatusCode, response.Header.Get("Content-Range"))
			}
			if tc.status < 400 && string(body) != tc.body {
				t.Fatalf("body %q", body)
			}
		})
	}
	response, err := client.Get(server.URL + "/other")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 404 {
		t.Fatalf("other path: %d", response.StatusCode)
	}
}

func TestHTTPMissingRangeWaitsAndPrioritizes(t *testing.T) {
	s, err := NewSource(bytes.NewReader([]byte("abcdefgh")), 8, 4)
	if err != nil {
		t.Fatal(err)
	}
	missing := make(chan int64, 1)
	server, err := Start(context.Background(), s, "sample.mp4", func(start, end int64) {
		select {
		case missing <- start:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan string, 1)
	go func() {
		r, err := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
		if err != nil {
			result <- err.Error()
			return
		}
		r.Header.Set("Range", "bytes=4-7")
		response, err := http.DefaultClient.Do(r)
		if err != nil {
			result <- err.Error()
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			result <- err.Error()
			return
		}
		result <- string(body)
	}()
	select {
	case off := <-missing:
		if off != 4 {
			t.Fatalf("priority %d", off)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case got := <-result:
		t.Fatalf("returned before publish: %q", got)
	default:
	}
	if _, err = s.Mark(4, 4); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-result:
		if got != "efgh" {
			t.Fatalf("body %q", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestHTTPFailedTransferDoesNotServeHoles(t *testing.T) {
	s, err := NewSource(bytes.NewReader([]byte("abcd")), 4, 4)
	if err != nil {
		t.Fatal(err)
	}
	missing := make(chan struct{}, 1)
	server, err := Start(context.Background(), s, "sample.mp4", func(int64, int64) {
		select {
		case missing <- struct{}{}:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	status := make(chan int, 1)
	go func() {
		r, err := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
		if err != nil {
			status <- 0
			return
		}
		response, err := http.DefaultClient.Do(r)
		if err != nil {
			status <- 0
			return
		}
		defer response.Body.Close()
		_, _ = io.Copy(io.Discard, response.Body)
		status <- response.StatusCode
	}()
	select {
	case <-missing:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	s.Fail(errors.New("sender disconnected"))
	select {
	case got := <-status:
		if got != 503 {
			t.Fatalf("status %d", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
