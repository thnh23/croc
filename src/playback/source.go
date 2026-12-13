// Package playback serves only file chunks whose writes have completed.
package playback

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// MaxChunks bounds the availability bitmap (2 MiB at this limit).
const MaxChunks int64 = 1 << 24

type Source struct {
	reader          io.ReaderAt
	Size, ChunkSize int64
	mu              sync.Mutex
	bits            []uint64
	count           int64
	notify          chan struct{}
	err             error
}

func NewSource(reader io.ReaderAt, size, chunkSize int64) (*Source, error) {
	if reader == nil || size <= 0 || chunkSize <= 0 || (size-1)/chunkSize+1 > MaxChunks {
		return nil, errors.New("invalid or oversized playback source")
	}
	chunks := (size-1)/chunkSize + 1
	return &Source{reader: reader, Size: size, ChunkSize: chunkSize, bits: make([]uint64, (chunks+63)/64), notify: make(chan struct{})}, nil
}

func (s *Source) ValidateChunk(offset int64, length int) error {
	if offset < 0 || offset >= s.Size || offset%s.ChunkSize != 0 {
		return errors.New("unaligned playback chunk")
	}
	want := min(s.ChunkSize, s.Size-offset)
	if int64(length) != want {
		return fmt.Errorf("playback chunk length %d, want %d", length, want)
	}
	return nil
}

// Mark is called after WriteAt succeeds. Duplicate chunks do not advance progress.
func (s *Source) Mark(offset int64, length int) (bool, error) {
	if err := s.ValidateChunk(offset, length); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	i := offset / s.ChunkSize
	mask := uint64(1) << uint(i%64)
	if s.bits[i/64]&mask != 0 {
		return false, nil
	}
	s.bits[i/64] |= mask
	s.count++
	close(s.notify)
	s.notify = make(chan struct{})
	return true, nil
}

func (s *Source) Complete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err == nil && s.count == (s.Size-1)/s.ChunkSize+1
}

func (s *Source) Available(offset int64) bool {
	if offset < 0 || offset >= s.Size {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	i := offset / s.ChunkSize
	return s.bits[i/64]&(uint64(1)<<uint(i%64)) != 0
}

func (s *Source) Fail(err error) {
	if err == nil {
		err = io.ErrClosedPipe
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
		close(s.notify)
	}
}

// ReadAtContext waits for a missing chunk, then returns the contiguous available
// prefix. It never exposes unwritten holes from a preallocated destination.
func (s *Source) ReadAtContext(ctx context.Context, p []byte, offset int64, missing func(int64, int64)) (int, error) {
	if offset < 0 {
		return 0, errors.New("negative playback offset")
	}
	if offset >= s.Size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		s.mu.Lock()
		if s.err != nil {
			err := s.err
			s.mu.Unlock()
			return 0, err
		}
		i := offset / s.ChunkSize
		if s.bits[i/64]&(uint64(1)<<uint(i%64)) != 0 {
			end := min(s.Size, offset+int64(len(p)))
			for next := (i + 1) * s.ChunkSize; next < end; next += s.ChunkSize {
				j := next / s.ChunkSize
				if s.bits[j/64]&(uint64(1)<<uint(j%64)) == 0 {
					end = next
					break
				}
			}
			s.mu.Unlock()
			return s.reader.ReadAt(p[:int(end-offset)], offset)
		}
		notify := s.notify
		s.mu.Unlock()
		if missing != nil {
			missing(i*s.ChunkSize, min(s.Size, (i+256)*s.ChunkSize))
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, ctx.Err()
		case <-notify:
			timer.Stop()
		case <-timer.C:
		}
	}
}
