package croc

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/playback"
	"github.com/schollz/croc/v11/src/utils"
)

const playbackFeature = "playback-range-v1"
const playbackRequiredFeature = "playback-required-v1"

// chunkPriority travels over the PAKE-encrypted control channel. The random
// identity binds requests to one fresh file transfer; sequence rejects replay.
type chunkPriority struct {
	ID       []byte `json:"id"`
	File     int    `json:"file"`
	Sequence uint64 `json:"seq"`
	Start    int64  `json:"start"`
	End      int64  `json:"end"`
}

type playbackState struct {
	ctx         context.Context
	source      *playback.Source
	server      *playback.Server
	reader      *os.File
	id          []byte
	verified    bool
	priorities  chan chunkPriority
	mu          sync.Mutex // HTTP callbacks only own these coalescing fields.
	lastStart   int64
	lastRequest time.Time
	sequence    uint64
}

// ReceiveAndPlay retains the loopback endpoint after Receive finishes. ctx is
// independent of Receive's transfer context, which is canceled on completion.
func (c *Client) ReceiveAndPlay(ctx context.Context) error {
	if !c.Options.Play || c.Options.IsSender || c.play != nil || ctx == nil {
		return errors.New("ReceiveAndPlay requires an unused Play receiver and context")
	}
	p := &playbackState{ctx: ctx, priorities: make(chan chunkPriority, 1), lastStart: -1}
	c.play = p
	stopCancel := context.AfterFunc(ctx, func() { c.stop.Cancel(); c.closeAttempt() })
	defer stopCancel()
	defer func() {
		if p.source != nil {
			p.source.Fail(errors.New("playback closed"))
		}
		if p.server != nil {
			_ = p.server.Close()
		}
		if p.reader != nil {
			_ = p.reader.Close()
		}
	}()
	if err := c.Receive(); err != nil {
		return err
	}
	if p.server == nil || !p.verified {
		return errors.New("playback transfer did not finish hash verification")
	}
	fmt.Fprintln(os.Stderr, "Download verified. Playback remains available; press Ctrl+C to stop.")
	select {
	case <-ctx.Done():
		return nil
	case err := <-p.server.Errors:
		if err == nil {
			err = errors.New("playback HTTP server stopped")
		}
		return err
	}
}

func (c *Client) validatePlaybackPeer(features []string) error {
	c.peerPlayback = supportsFeature(features, playbackFeature)
	c.peerRequiresPlayback = supportsFeature(features, playbackRequiredFeature)
	if c.Options.Play && !c.peerPlayback {
		return errors.New("sender does not support receive --play")
	}
	if c.peerRequiresPlayback && (!c.Options.IsSender || c.Options.Streaming || !c.peerPlayback) {
		return errors.New("invalid playback peer mode")
	}
	return nil
}

func (c *Client) validatePlaybackOffer(info SenderInfo) error {
	if !c.Options.Play {
		return nil
	}
	if c.play == nil {
		return errors.New("use ReceiveAndPlay for a Play receiver")
	}
	if len(info.FilesToTransfer) != 1 || len(info.EmptyFoldersToTransfer) != 0 || info.SendingText {
		return errors.New("receive --play requires one regular, nonempty media file")
	}
	f := info.FilesToTransfer[0]
	if f.Size <= 0 || (f.Size-1)/(models.TCP_BUFFER_SIZE/2)+1 > playback.MaxChunks || !f.Mode.IsRegular() || f.Symlink != "" || f.TempFile || f.Streaming || len(f.Hash) == 0 {
		return errors.New("unsupported playback file (regular file, known size and hash required)")
	}
	switch strings.ToLower(info.HashAlgorithm) {
	case "", "xxhash", "md5", "highway":
	default:
		return errors.New("receive --play requires a full-file hash: send with --hash xxhash")
	}
	return nil
}

// Called under receiveMutex before any data workers are admitted.
func (c *Client) preparePlaybackFile(name string) error {
	if !c.Options.Play {
		return nil
	}
	p := c.play
	if p == nil || p.source != nil {
		return errors.New("playback file already initialized")
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return err
	}
	reader, err := root.Open(name)
	if err != nil {
		return err
	}
	writeStat, err := c.CurrentFile.Stat()
	if err != nil {
		reader.Close()
		return err
	}
	readStat, err := reader.Stat()
	if err != nil || !os.SameFile(writeStat, readStat) {
		reader.Close()
		return errors.New("playback destination changed while opening")
	}
	source, err := playback.NewSource(reader, writeStat.Size(), models.TCP_BUFFER_SIZE/2)
	if err != nil {
		reader.Close()
		return err
	}
	id := make([]byte, 16)
	if _, err = rand.Read(id); err != nil {
		reader.Close()
		return err
	}
	p.id, p.reader, p.source = id, reader, source
	server, err := playback.Start(p.ctx, source, name, func(start, end int64) {
		p.mu.Lock()
		defer p.mu.Unlock()
		// One callback window covers up to 8 MiB. Collapse repeated wakeups
		// caused by unrelated chunks and bound control traffic to 20/s.
		if time.Since(p.lastRequest) < 50*time.Millisecond {
			return
		}
		if start == p.lastStart && time.Since(p.lastRequest) < time.Second {
			return
		}
		p.lastRequest = time.Now()
		p.lastStart = start
		p.sequence++
		request := chunkPriority{ID: id, File: 0, Sequence: p.sequence, Start: start, End: end}
		select {
		case <-p.priorities:
		default:
		}
		p.priorities <- request
	})
	if err != nil {
		return err
	}
	p.server = server
	fmt.Fprintf(os.Stderr, "\nPlayback URL (open in VLC/mpv): %s\nKeep this receiver running until playback ends.\n", server.URL)
	return nil
}

func (c *Client) verifyPlaybackFile(index int) (bool, error) {
	if !c.Options.Play || c.play == nil || c.play.source == nil {
		return false, nil
	}
	p := c.play
	if !p.source.Complete() {
		return true, errors.New("playback file closed before all chunks arrived")
	}
	hash, err := utils.HashOpenFileCtx(c.clientContext(), p.reader, c.Options.HashAlgorithm)
	if err != nil {
		p.source.Fail(err)
		return true, err
	}
	if !bytes.Equal(hash, c.FilesToTransfer[index].Hash) {
		err = errors.New("playback file hash mismatch")
		p.source.Fail(err)
		return true, err
	}
	p.verified = true
	c.FilesHasFinished[index] = struct{}{}
	return true, nil
}

func (c *Client) playbackPriorities() <-chan chunkPriority {
	if c.play == nil {
		return nil
	}
	return c.play.priorities
}

func (c *Client) currentPlaybackID() []byte {
	if c.play == nil {
		return nil
	}
	return c.play.id
}

func (c *Client) playbackErrors() <-chan error {
	if c.play == nil || c.play.server == nil {
		return nil
	}
	return c.play.server.Errors
}

func (c *Client) sendPlaybackPriority(request chunkPriority) error {
	b, err := json.Marshal(request)
	if err != nil {
		return err
	}
	return message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeChunkPriority, Bytes: b})
}

func (c *Client) acceptPlaybackRequest(request RemoteFileRequest) error {
	if !c.peerRequiresPlayback {
		if len(request.PlaybackID) != 0 {
			return errors.New("unnegotiated playback request")
		}
		return nil
	}
	if len(request.PlaybackID) != 16 || len(request.CurrentFileChunkRanges) != 0 || len(c.FilesToTransfer) != 1 || request.FilesToTransferCurrentNum != 0 {
		return errors.New("playback requires one fresh whole-file request")
	}
	if len(c.playbackID) != 0 {
		return errors.New("duplicate playback file request")
	}
	f := c.FilesToTransfer[0]
	if f.Size <= 0 || (f.Size-1)/(models.TCP_BUFFER_SIZE/2)+1 > playback.MaxChunks || f.Symlink != "" || f.TempFile || !f.Mode.IsRegular() {
		return errors.New("unsupported playback request")
	}
	c.playbackID = append([]byte(nil), request.PlaybackID...)
	c.playbackSequence = 0
	return nil
}

func (c *Client) processChunkPriority(m message.Message) error {
	if !c.Options.IsSender || !c.peerRequiresPlayback || len(m.Bytes) > 1024 {
		return errors.New("unexpected chunk priority")
	}
	var request chunkPriority
	if err := json.Unmarshal(m.Bytes, &request); err != nil {
		return err
	}
	if !bytes.Equal(request.ID, c.playbackID) || len(request.ID) != 16 || request.File != 0 {
		return errors.New("chunk priority belongs to another transfer")
	}
	if request.Sequence <= c.playbackSequence {
		return nil
	}
	c.playbackSequence = request.Sequence
	c.senderDataMu.Lock()
	queue := c.senderChunkQueue
	c.senderDataMu.Unlock()
	if queue == nil {
		return nil
	} // a late seek can race the final close exchange
	return queue.prioritize(request.Start, request.End)
}
