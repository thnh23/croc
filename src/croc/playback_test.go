package croc

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/compress"
	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/playback"
	"github.com/schollz/croc/v11/src/utils"
)

// Exercise the actual data worker, not just offset allocation: ReadAt returns
// n > 0 together with EOF for a short tail, even when earlier chunks remain.
func TestPlaybackSendDataContinuesAfterPrioritizedTail(t *testing.T) {
	const chunkSize = int64(models.TCP_BUFFER_SIZE / 2)
	for _, tc := range []struct {
		name      string
		size      int64
		tailFirst bool
	}{
		{"short-tail-first", 3*chunkSize + 17, true},
		{"aligned-tail-first", 4 * chunkSize, true},
		{"sequential-short-tail", 3*chunkSize + 17, false},
	} {
		for _, compressed := range []bool{false, true} {
			name := tc.name + "/raw"
			if compressed {
				name = tc.name + "/compressed"
			}
			t.Run(name, func(t *testing.T) {
				data := make([]byte, tc.size)
				for i := range data {
					data[i] = byte(i % 251)
				}
				path := filepath.Join(t.TempDir(), "video.mp4")
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
				file, err := os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				defer file.Close()
				queue := newRequestedChunkQueue(nil, tc.size, chunkSize, nil)
				if err := queue.enablePriority(tc.size, chunkSize); err != nil {
					t.Fatal(err)
				}
				tail := (tc.size - 1) / chunkSize * chunkSize
				if tc.tailFirst {
					if err := queue.prioritize(tail, tc.size); err != nil {
						t.Fatal(err)
					}
				}
				queue.compressed = compressed
				queue.progress = func(int64, int) {}
				aead, err := crypt.NewAESGCM(make([]byte, 32))
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				attemptCtx, attemptCancel := context.WithCancelCause(ctx)
				defer attemptCancel(nil)
				attempt := &transferAttemptState{ctx: attemptCtx, cancel: attemptCancel, errc: make(chan error, 1)}
				client := &Client{stop: newStop(ctx), mutex: new(sync.Mutex), dataAEAD: aead}
				defer client.stop.Cancel()
				local, peer := net.Pipe()
				sender, receiver := comm.New(local), comm.New(peer)
				defer sender.Close()
				defer receiver.Close()
				stopClose := context.AfterFunc(ctx, func() { sender.Close(); receiver.Close() })
				defer stopClose()
				done := make(chan struct{})
				go func() { defer close(done); defer sender.Close(); client.sendData(0, sender, file, queue, attempt) }()
				received := make([]byte, len(data))
				seen := make(map[int64]bool)
				for len(seen) < queue.total {
					frame, err := receiver.Receive()
					if err != nil {
						t.Fatalf("receive data after %d/%d chunks: %v", len(seen), queue.total, err)
					}
					plain, err := crypt.DecryptAEAD(frame, aead)
					if err != nil {
						t.Fatal(err)
					}
					if compressed {
						plain, err = compress.Decompress(plain, 8+chunkSize)
						if err != nil {
							t.Fatal(err)
						}
					}
					if len(plain) < 9 {
						t.Fatalf("short frame: %d", len(plain))
					}
					offset := int64(binary.LittleEndian.Uint64(plain[:8]))
					if len(seen) == 0 && tc.tailFirst && offset != tail {
						t.Fatalf("first offset %d, want tail %d", offset, tail)
					}
					if err := chunkFits(tc.size, uint64(offset), len(plain)-8); err != nil {
						t.Fatal(err)
					}
					if seen[offset] {
						t.Fatalf("duplicate offset %d", offset)
					}
					seen[offset] = true
					copy(received[offset:], plain[8:])
				}
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				select {
				case err := <-attempt.errc:
					t.Fatalf("sender error: %v", err)
				default:
				}
				if len(seen) != queue.total || queue.completed != queue.total || !bytes.Equal(received, data) {
					t.Fatalf("worker stopped before all chunks: received=%d completed=%d want=%d equal=%v", len(seen), queue.completed, queue.total, bytes.Equal(received, data))
				}
			})
		}
	}
}

func TestPlaybackPriorityClaimsExactlyOnce(t *testing.T) {
	q := newRequestedChunkQueue(nil, 65, 4, nil)
	if err := q.enablePriority(65, 4); err != nil {
		t.Fatal(err)
	}
	first, ok := q.claim()
	if !ok || first != 0 {
		t.Fatalf("first %d %v", first, ok)
	}
	if err := q.prioritize(48, 65); err != nil {
		t.Fatal(err)
	}
	next, ok := q.claim()
	if !ok || next != 48 {
		t.Fatalf("priority %d %v", next, ok)
	}
	// Reprioritizing a window must not issue its in-flight chunk twice.
	if err := q.prioritize(48, 65); err != nil {
		t.Fatal(err)
	}
	seen := map[int64]bool{first: true, next: true}
	for {
		off, ok := q.claim()
		if !ok {
			break
		}
		if seen[off] {
			t.Fatalf("duplicate %d", off)
		}
		seen[off] = true
	}
	if len(seen) != 17 {
		t.Fatalf("received %d chunks", len(seen))
	}
	for _, window := range [][2]int64{{-1, 4}, {1, 4}, {0, 66}, {8, 4}} {
		if err := q.prioritize(window[0], window[1]); err == nil {
			t.Fatalf("accepted %v", window)
		}
	}
}

func TestPlaybackPriorityIdentityAndSequence(t *testing.T) {
	q := newRequestedChunkQueue(nil, 64, 4, nil)
	if err := q.enablePriority(64, 4); err != nil {
		t.Fatal(err)
	}
	id := []byte("0123456789abcdef")
	c := &Client{Options: Options{IsSender: true}, peerRequiresPlayback: true, playbackID: id, senderChunkQueue: q}
	send := func(request chunkPriority) error {
		b, err := json.Marshal(request)
		if err != nil {
			return err
		}
		return c.processChunkPriority(message.Message{Type: message.TypeChunkPriority, Bytes: b})
	}
	if err := send(chunkPriority{ID: []byte("wrong-transfer!!"), Sequence: 1, End: 4}); err == nil {
		t.Fatal("accepted wrong transfer")
	}
	if err := send(chunkPriority{ID: id, Sequence: 2, Start: 32, End: 40}); err != nil {
		t.Fatal(err)
	}
	if err := send(chunkPriority{ID: id, Sequence: 1, Start: 0, End: 8}); err != nil {
		t.Fatal(err)
	}
	off, ok := q.claim()
	if !ok || off != 32 {
		t.Fatalf("stale request replaced priority: %d %v", off, ok)
	}
}

func TestPlaybackConcurrentPriorityWorkers(t *testing.T) {
	q := newRequestedChunkQueue(nil, 4*1001, 4, nil)
	if err := q.enablePriority(4*1001, 4); err != nil {
		t.Fatal(err)
	}
	if err := q.prioritize(4*900, 4*1001); err != nil {
		t.Fatal(err)
	}
	counts := make([]int, 1001)
	var mu sync.Mutex
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				off, ok := q.claim()
				if !ok {
					return
				}
				mu.Lock()
				counts[off/4]++
				mu.Unlock()
				q.complete()
			}
		}()
	}
	workers.Wait()
	for i, count := range counts {
		if count != 1 {
			t.Fatalf("chunk %d claimed %d times", i, count)
		}
	}
	if q.completed != q.total {
		t.Fatalf("completion %d/%d", q.completed, q.total)
	}
}

func TestPlaybackRejectsUnsupportedOffers(t *testing.T) {
	c := &Client{Options: Options{Play: true}, play: &playbackState{}}
	valid := SenderInfo{FilesToTransfer: []FileInfo{{Name: "video.mp4", Size: 100, Hash: []byte{1}}}, HashAlgorithm: "xxhash"}
	if err := c.validatePlaybackOffer(valid); err != nil {
		t.Fatal(err)
	}
	for _, algorithm := range []string{"imohash", "imohash-v2"} {
		offer := valid
		offer.HashAlgorithm = algorithm
		if err := c.validatePlaybackOffer(offer); err == nil {
			t.Fatalf("accepted %s", algorithm)
		}
	}
	multiple := valid
	multiple.FilesToTransfer = append(append([]FileInfo(nil), valid.FilesToTransfer...), valid.FilesToTransfer[0])
	if err := c.validatePlaybackOffer(multiple); err == nil {
		t.Fatal("accepted multiple files")
	}
	if err := c.validatePlaybackPeer(nil); err == nil {
		t.Fatal("accepted incompatible peer")
	}
}

func TestPlaybackFullHashVerification(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		t.Run(map[bool]string{false: "matching", true: "corrupt"}[corrupt], func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "video.mp4")
			original := []byte("abcdefgh")
			if err := os.WriteFile(name, original, 0600); err != nil {
				t.Fatal(err)
			}
			expected, err := utils.HashFile(name, "xxhash")
			if err != nil {
				t.Fatal(err)
			}
			if corrupt {
				if err = os.WriteFile(name, []byte("abcdefgX"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			reader, err := os.Open(name)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			source, err := playback.NewSource(reader, 8, 4)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = source.Mark(0, 4); err != nil {
				t.Fatal(err)
			}
			if _, err = source.Mark(4, 4); err != nil {
				t.Fatal(err)
			}
			c := &Client{Options: Options{Play: true, HashAlgorithm: "xxhash"}, play: &playbackState{source: source, reader: reader}, FilesToTransfer: []FileInfo{{Hash: expected}}, FilesHasFinished: make(map[int]struct{})}
			handled, err := c.verifyPlaybackFile(0)
			if !handled || (err != nil) != corrupt || c.play.verified == corrupt {
				t.Fatalf("verification: handled=%v verified=%v err=%v", handled, c.play.verified, err)
			}
			if corrupt {
				if source.Complete() {
					t.Fatal("corrupt source remains available")
				}
			} else {
				actual, err := utils.HashOpenFileCtx(c.clientContext(), reader, "xxhash")
				if err != nil || !bytes.Equal(actual, expected) {
					t.Fatal("verified reader changed")
				}
			}
		})
	}
}
