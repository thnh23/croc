package croc

import (
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/schollz/croc/v11/src/comm"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/playback"
	"github.com/schollz/croc/v11/src/utils"
)

// requestedChunkQueue assigns every requested file offset to exactly one
// worker. Workers may join after transfer start without changing ownership of
// chunks already claimed by another connection. Offsets are generated from the
// chunk ranges as they are claimed. Only negotiated playback adds a bounded
// bitmap and a small priority window.
type requestedChunkQueue struct {
	workers    sync.WaitGroup
	compressed bool
	progress   func(int64, int)
	mu         sync.Mutex
	ranges     []int64
	next       int   // index of the current range start in ranges
	step       int64 // chunks already claimed from the current range
	total      int
	completed  int
	done       sync.Once
	onDone     func()
	priority   []int64
	claimed    []uint64 // allocated only for negotiated whole-file playback
	fileSize   int64
	chunkSize  int64
}

func newRequestedChunkQueue(ranges []int64, fileSize, chunkSize int64, onDone func()) *requestedChunkQueue {
	if len(ranges) == 0 {
		ranges = []int64{chunkSize, 0, int64(utils.ChunkRangesCount(nil, fileSize, chunkSize))}
	}
	queue := &requestedChunkQueue{ranges: ranges, next: 1, onDone: onDone}
	// claim hands out exactly total offsets, otherwise onDone would never run
	for i := 2; i < len(ranges); i += 2 {
		if ranges[i] > 0 {
			queue.total += int(ranges[i])
		}
	}
	if queue.total == 0 {
		queue.signalDone()
	}
	return queue
}

func (q *requestedChunkQueue) claim() (int64, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.priority) > 0 {
		offset := q.priority[0]
		q.priority = q.priority[1:]
		if q.claimOffset(offset) {
			return offset, true
		}
	}
	for ; q.next+1 < len(q.ranges); q.next += 2 {
		for q.step < q.ranges[q.next+1] {
			offset := q.ranges[q.next] + q.step*q.ranges[0]
			q.step++
			if q.claimOffset(offset) {
				return offset, true
			}
		}
		q.step = 0
	}
	return 0, false
}

func (q *requestedChunkQueue) claimOffset(offset int64) bool {
	if q.claimed == nil {
		return true
	}
	i := offset / q.chunkSize
	mask := uint64(1) << uint(i%64)
	if q.claimed[i/64]&mask != 0 {
		return false
	}
	q.claimed[i/64] |= mask
	return true
}

// Called before workers start. Legacy queues retain their constant memory use.
func (q *requestedChunkQueue) enablePriority(size, chunkSize int64) error {
	if size <= 0 || chunkSize <= 0 || (size-1)/chunkSize+1 > playback.MaxChunks || len(q.ranges) != 3 || q.ranges[1] != 0 || q.ranges[0] != chunkSize || q.ranges[2] != (size-1)/chunkSize+1 {
		return errors.New("priority requires a bounded whole-file queue")
	}
	q.fileSize, q.chunkSize = size, chunkSize
	q.claimed = make([]uint64, (((size-1)/chunkSize+1)+63)/64)
	return nil
}

func (q *requestedChunkQueue) prioritize(start, end int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.claimed == nil || start < 0 || start >= end || end > q.fileSize || start%q.chunkSize != 0 || end-start > 256*q.chunkSize {
		return fmt.Errorf("invalid chunk priority window [%d,%d)", start, end)
	}
	q.priority = q.priority[:0]
	log.Debugf("prioritizing playback bytes [%d,%d)", start, end)
	for offset := start; offset < end; offset += q.chunkSize {
		q.priority = append(q.priority, offset)
	}
	return nil
}

func (q *requestedChunkQueue) complete() {
	q.mu.Lock()
	q.completed++
	finished := q.completed == q.total
	q.mu.Unlock()
	if finished {
		q.signalDone()
	}
}

func (q *requestedChunkQueue) signalDone() {
	q.done.Do(func() {
		if q.onDone != nil {
			q.onDone()
		}
	})
}

func (c *Client) startSenderChunkQueue(attempt *transferAttemptState, file *os.File) {
	c.startSenderUnit(attempt, file, c.FilesToTransfer[c.FilesToTransferCurrentNum].Size,
		c.currentFileUsesCompression(), c.CurrentFileChunkRanges, nil)
}

func (c *Client) startSenderUnit(attempt *transferAttemptState, file *os.File, size int64, compressed bool, ranges []int64, progress func(int64, int)) {
	queue := newRequestedChunkQueue(
		ranges,
		size,
		models.TCP_BUFFER_SIZE/2,
		func() {
			log.Debug("closing file")
			if err := file.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				log.Errorf("error closing file: %v", err)
			}
		},
	)
	queue.compressed = compressed
	queue.progress = progress
	if c.peerRequiresPlayback {
		if err := queue.enablePriority(size, models.TCP_BUFFER_SIZE/2); err != nil {
			_ = file.Close()
			attempt.report(err)
			return
		}
	}
	c.senderDataMu.Lock()
	c.senderChunkQueue = queue
	c.senderDataAttempt = attempt
	c.senderDataFile = file
	c.senderDataWorkers = make(map[*comm.Comm]struct{})
	c.senderWorkerSequence = 0
	c.senderDataMu.Unlock()

	connections := c.connectionsSnapshot()
	if len(connections) > 0 {
		connections = connections[1:]
	}
	for i, connection := range connections {
		if connection != nil {
			log.Debugf("starting sending over comm %d", i)
			c.startLateSenderWorker(connection, attempt)
		}
	}
}

func (c *Client) startLateSenderWorker(dataConn *comm.Comm, expectedAttempt *transferAttemptState) {
	if dataConn == nil {
		return
	}
	c.senderDataMu.Lock()
	queue, file, attempt := c.senderChunkQueue, c.senderDataFile, c.senderDataAttempt
	if queue == nil || file == nil || attempt == nil || attempt != expectedAttempt {
		c.senderDataMu.Unlock()
		return
	}
	if _, exists := c.senderDataWorkers[dataConn]; exists {
		c.senderDataMu.Unlock()
		return
	}
	c.senderDataWorkers[dataConn] = struct{}{}
	workerID := c.senderWorkerSequence
	c.senderWorkerSequence++
	queue.workers.Add(1)
	c.senderDataMu.Unlock()
	go func() { defer queue.workers.Done(); c.sendData(workerID, dataConn, file, queue, attempt) }()
}

// Detach under the same lock used to admit late workers, then join every
// admitted worker before a new payload may use these untagged data frames.
func (c *Client) joinSenderUnit() {
	c.senderDataMu.Lock()
	queue := c.senderChunkQueue
	c.senderChunkQueue, c.senderDataFile, c.senderDataAttempt = nil, nil, nil
	c.senderDataMu.Unlock()
	if queue != nil {
		queue.workers.Wait()
	}
}
