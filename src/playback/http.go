package playback

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Server struct {
	URL    string
	Errors <-chan error
	http   *http.Server
	cancel context.CancelFunc
}

// Start binds only loopback and serves one opaque URL. The caller retains the
// ReaderAt and closes it after closing the server.
func Start(ctx context.Context, source *Source, name string, missing func(int64, int64)) (*Server, error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	var token [24]byte
	if _, err = rand.Read(token[:]); err != nil {
		listener.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	route := "/media/" + hex.EncodeToString(token[:])
	slots := make(chan struct{}, 8)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != route {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", 405)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "too many playback readers", 503)
			return
		}
		start, end, partial, err := byteRange(r.Header.Get("Range"), source.Size)
		if err != nil {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", source.Size))
			http.Error(w, "range not satisfiable", 416)
			return
		}
		// Without an entity validator, If-Range falls back to the whole entity.
		if r.Header.Get("If-Range") != "" {
			start, end, partial = 0, source.Size, false
		}
		contentType := mime.TypeByExtension(strings.ToLower(filepath.Ext(name)))
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		requestCtx, requestCancel := context.WithCancel(r.Context())
		stop := context.AfterFunc(ctx, requestCancel)
		defer stop()
		defer requestCancel()
		buf := make([]byte, 64*1024)
		var n int
		if r.Method == http.MethodGet {
			n, err = source.ReadAtContext(requestCtx, buf[:int(min(int64(len(buf)), end-start))], start, missing)
			if err != nil {
				http.Error(w, "playback unavailable", 503)
				return
			}
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", strconv.FormatInt(end-start, 10))
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if partial {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, source.Size))
			w.WriteHeader(206)
		} else {
			w.WriteHeader(200)
		}
		if r.Method == http.MethodHead {
			return
		}
		for start < end {
			if n == 0 {
				panic(http.ErrAbortHandler)
			}
			if _, err = w.Write(buf[:n]); err != nil {
				return
			}
			start += int64(n)
			if start == end {
				return
			}
			n, err = source.ReadAtContext(requestCtx, buf[:int(min(int64(len(buf)), end-start))], start, missing)
			if err != nil {
				panic(http.ErrAbortHandler)
			}
		}
	})
	errorsCh := make(chan error, 1)
	s := &Server{URL: "http://" + listener.Addr().String() + route, Errors: errorsCh, cancel: cancel}
	s.http = &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 * 1024}
	go func() {
		err := s.http.Serve(listener)
		if !errors.Is(err, http.ErrServerClosed) {
			errorsCh <- err
		}
		close(errorsCh)
	}()
	return s, nil
}

func (s *Server) Close() error { s.cancel(); return s.http.Close() }

// byteRange returns an exclusive end. Multiple ranges are ignored, as permitted
// by HTTP, so this endpoint does not need an unbounded multipart response.
func byteRange(value string, size int64) (start, end int64, partial bool, err error) {
	start, end = 0, size
	if value == "" || !strings.HasPrefix(value, "bytes=") || strings.Contains(value, ",") {
		return
	}
	a, b, ok := strings.Cut(strings.TrimSpace(strings.TrimPrefix(value, "bytes=")), "-")
	invalid := errors.New("invalid byte range")
	if !ok {
		err = invalid
		return
	}
	if a == "" {
		n, e := strconv.ParseInt(b, 10, 64)
		if e != nil || n <= 0 {
			err = invalid
			return
		}
		start = max(int64(0), size-n)
	} else {
		start, err = strconv.ParseInt(a, 10, 64)
		if err != nil || start < 0 || start >= size {
			err = invalid
			return
		}
		if b != "" {
			last, e := strconv.ParseInt(b, 10, 64)
			if e != nil || last < start {
				err = invalid
				return
			}
			if last < size {
				end = last + 1
			}
		}
	}
	partial = true
	return
}
