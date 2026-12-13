package croc

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/stream"
)

const (
	liveStreamFeature         = "stream-v1"
	liveStreamRequiredFeature = "stream-required-v1"
	liveStreamVersion         = 1
	liveControlJSONLimit      = 64 * 1024
	liveControlPayloadLimit   = 4 * 1024
	liveDataMarker            = "croc-stream-data-v1"
	liveDataStartTimeout      = 30 * time.Second
)

// All protocol fields are owned by the control loop. Data workers receive key
// material before starting (sender) or via receiveReady (receiver), and return
// their byte count through results. Closing the I/O endpoints unblocks workers.
type liveStreamState struct {
	input         io.ReadCloser
	output        io.WriteCloser
	closeOnce     sync.Once
	outputOnce    sync.Once
	outputErr     error
	receiveReady  chan struct{}
	results       chan liveStreamResult
	key           []byte
	transferID    []byte
	offerSent     bool
	offerReceived bool
	readyReceived bool
	localDone     bool
	localBytes    int64
	peerDone      bool
	peerBytes     uint64
	doneSent      bool
}

type liveStreamResult struct{ bytes int64 }

type liveStreamOffer struct {
	TransferID []byte   `json:"id"`
	File       FileInfo `json:"file"`
}

type liveStreamStatus struct {
	TransferID []byte `json:"id"`
	Bytes      uint64 `json:"bytes,omitempty"`
}

func newLiveStreamState() *liveStreamState {
	return &liveStreamState{
		receiveReady: make(chan struct{}),
		results:      make(chan liveStreamResult, 1),
	}
}

func (s *liveStreamState) closeIO() {
	s.closeOnce.Do(func() {
		if s.input != nil {
			_ = s.input.Close()
		}
		_ = s.closeOutput()
	})
}

func (s *liveStreamState) closeOutput() error {
	s.outputOnce.Do(func() {
		if s.output != nil {
			s.outputErr = s.output.Close()
		}
	})
	return s.outputErr
}

// SendStream sends a source of unknown length without staging it on disk.
// The client must be constructed with Streaming and IsSender set. The method
// takes ownership of input and closes it on return/cancellation; Close must
// unblock Read. One live stream is allowed per client, without reconnect/resume.
func (c *Client) SendStream(input io.ReadCloser) error {
	if !c.Options.Streaming || !c.Options.IsSender || c.live != nil || input == nil {
		return errors.New("SendStream requires an unused Streaming sender and an input")
	}
	c.live = newLiveStreamState()
	c.live.input = input
	defer c.live.closeIO()
	return c.Send([]FileInfo{{Name: "stdin", FolderRemote: ".", Streaming: true, IsEncrypted: true}}, nil, 0)
}

// ReceiveStream writes authenticated bytes immediately, without creating files.
// The client must be constructed with Streaming set and IsSender unset. It takes
// ownership of output; Close must unblock Write. Success requires authenticated
// FIN plus the stream-done/stream-closed exchange, not a transport disconnect.
func (c *Client) ReceiveStream(output io.WriteCloser) error {
	if !c.Options.Streaming || c.Options.IsSender || c.live != nil || output == nil {
		return errors.New("ReceiveStream requires an unused Streaming receiver and an output")
	}
	c.live = newLiveStreamState()
	c.live.output = output
	defer c.live.closeIO()
	return c.Receive()
}

func (c *Client) validateLivePeer(features []string) error {
	capable := supportsFeature(features, liveStreamFeature)
	required := supportsFeature(features, liveStreamRequiredFeature)
	if required && !capable {
		return errors.New("peer required live streaming without stream-v1 support")
	}
	if c.Options.Streaming && (!capable || !required) {
		return errors.New("live streaming requires both peers to use croc stream with stream-v1 support")
	}
	if !c.Options.Streaming && required {
		return errors.New("peer is sending a live stream; receive it using croc stream <code>")
	}
	return nil
}

func rejectLiveFileManifest(info SenderInfo) error {
	for _, entries := range [][]FileInfo{info.FilesToTransfer, info.EmptyFoldersToTransfer} {
		for _, entry := range entries {
			if entry.Streaming {
				return errors.New("streaming metadata requires a negotiated stream-offer, not a file manifest")
			}
		}
	}
	return nil
}

func liveControlAllowed(kind message.Type) bool {
	switch kind {
	case message.TypePAKE, message.TypePAKEConfirm,
		message.TypeSASInit, message.TypeSASReveal, message.TypeSASResult,
		message.TypeQUICOffer, message.TypeTransportSelect, message.TypeExternalIP,
		message.TypeStreamOffer, message.TypeStreamReady, message.TypeStreamDone,
		message.TypeStreamClosed, message.TypeError:
		return true
	}
	return false
}

func (c *Client) liveResults() <-chan liveStreamResult {
	if c.live == nil {
		return nil
	}
	return c.live.results
}

func (c *Client) sendLiveControl(kind message.Type, payload any) error {
	if !c.Options.Streaming || len(c.Key) != stream.KeySize || c.connection(0) == nil || !c.lifecycleSnapshot().ChannelSecured {
		return errors.New("live control requires an activated PAKE-authenticated channel")
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if len(encoded) > liveControlPayloadLimit {
		return errors.New("live control payload exceeds limit")
	}
	return message.Send(c.connection(0), c.Key, message.Message{Type: kind, Version: liveStreamVersion, Bytes: encoded})
}

func decodeLiveControl(m message.Message, dst any) error {
	if m.Version != liveStreamVersion || len(m.Bytes) == 0 || len(m.Bytes) > liveControlPayloadLimit {
		return errors.New("invalid live control version or payload size")
	}
	decoder := json.NewDecoder(bytes.NewReader(m.Bytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return fmt.Errorf("invalid live control payload: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("trailing live control payload")
	}
	return nil
}

func (c *Client) updateLiveState(attempt *transferAttemptState) error {
	if c.live == nil || attempt == nil {
		return errors.New("live input/output is not configured")
	}
	if !c.Options.IsSender || !c.lifecycleSnapshot().ChannelSecured || c.live.offerSent {
		return nil
	}
	if c.connection(1) == nil {
		return errors.New("live stream has no data connection")
	}
	if len(c.FilesToTransfer) != 1 || !c.FilesToTransfer[0].Streaming {
		return errors.New("live sender requires one streaming metadata entry")
	}
	id := make([]byte, stream.TransferIDSize)
	if _, err := rand.Read(id); err != nil {
		return fmt.Errorf("generate live transfer ID: %w", err)
	}
	key, err := stream.DeriveKey(c.Key, stream.KeyContext{
		SessionID: attempt.sas.sessionID, TransferID: id, Direction: stream.DirectionSenderToReceiver,
	})
	if err != nil {
		return err
	}
	c.live.transferID, c.live.key = id, key
	offer := liveStreamOffer{TransferID: id, File: c.FilesToTransfer[0]}
	if err := c.sendLiveControl(message.TypeStreamOffer, offer); err != nil {
		return err
	}
	c.live.offerSent = true
	c.updateLifecycle(func(state *transferLifecycle) { state.FileInfoTransferred = true })
	return nil
}

func (c *Client) processLiveControl(m message.Message, attempt *transferAttemptState) (bool, error) {
	if !c.Options.Streaming || c.live == nil || attempt == nil || !c.lifecycleSnapshot().ChannelSecured || len(c.Key) != stream.KeySize {
		return false, errors.New("unexpected live control message")
	}
	s := c.live
	if m.Type == message.TypeStreamOffer {
		if c.Options.IsSender || s.offerReceived {
			return false, errors.New("duplicate or wrong-direction live stream offer")
		}
		var offer liveStreamOffer
		if err := decodeLiveControl(m, &offer); err != nil {
			return false, err
		}
		file := offer.File
		if !file.Streaming || file.Name != "stdin" || file.FolderRemote != "." || file.FolderSource != "" ||
			file.Size != 0 || len(file.Hash) != 0 || file.Symlink != "" || file.TempFile || file.IsCompressed || !file.IsEncrypted {
			return false, errors.New("invalid live stream metadata")
		}
		key, err := stream.DeriveKey(c.Key, stream.KeyContext{
			SessionID: attempt.sas.sessionID, TransferID: offer.TransferID, Direction: stream.DirectionSenderToReceiver,
		})
		if err != nil {
			return false, err
		}
		s.transferID, s.key, s.offerReceived = bytes.Clone(offer.TransferID), key, true
		c.FilesToTransfer = []FileInfo{file}
		c.updateLifecycle(func(state *transferLifecycle) {
			state.FileInfoTransferred = true
			state.RecipientRequested = true
		})
		c.clearReceiveStatus()
		c.markTransferStarted()
		close(s.receiveReady)
		return false, c.sendLiveControl(message.TypeStreamReady, liveStreamStatus{TransferID: s.transferID})
	}

	var status liveStreamStatus
	if err := decodeLiveControl(m, &status); err != nil {
		return false, err
	}
	if len(status.TransferID) != stream.TransferIDSize || !bytes.Equal(status.TransferID, s.transferID) {
		return false, errors.New("live stream control has an unexpected transfer ID")
	}
	switch m.Type {
	case message.TypeStreamReady:
		if !c.Options.IsSender || !s.offerSent || s.readyReceived || status.Bytes != 0 {
			return false, errors.New("unexpected or duplicate stream-ready")
		}
		s.readyReceived = true
		c.updateLifecycle(func(state *transferLifecycle) {
			state.RecipientRequested = true
			state.FileTransferred = true
		})
		c.markTransferStarted()
		return false, c.startLiveSender(attempt)
	case message.TypeStreamDone:
		if !c.Options.IsSender || !s.readyReceived || s.peerDone {
			return false, errors.New("unexpected or duplicate stream-done")
		}
		s.peerDone, s.peerBytes = true, status.Bytes
		return c.finishLiveSender()
	case message.TypeStreamClosed:
		if c.Options.IsSender || !s.localDone || !s.doneSent || status.Bytes != uint64(s.localBytes) {
			return false, errors.New("stream-closed before authenticated completion or with an incorrect byte count")
		}
		c.markLiveSuccessful()
		return true, nil
	default:
		return false, errors.New("unknown live control message")
	}
}

func (c *Client) processLiveResult(result liveStreamResult) (bool, error) {
	if c.live == nil || c.live.localDone || result.bytes < 0 {
		return false, errors.New("unexpected live data completion")
	}
	s := c.live
	s.localDone, s.localBytes = true, result.bytes
	if c.Options.IsSender {
		return c.finishLiveSender()
	}
	s.doneSent = true
	return false, c.sendLiveControl(message.TypeStreamDone, liveStreamStatus{TransferID: s.transferID, Bytes: uint64(s.localBytes)})
}

func (c *Client) finishLiveSender() (bool, error) {
	s := c.live
	if !s.localDone || !s.peerDone {
		return false, nil
	}
	if uint64(s.localBytes) != s.peerBytes {
		return false, errors.New("live sender/receiver byte counts differ")
	}
	if err := c.sendLiveControl(message.TypeStreamClosed, liveStreamStatus{TransferID: s.transferID, Bytes: s.peerBytes}); err != nil {
		return false, err
	}
	c.markLiveSuccessful()
	return true, nil
}

func (c *Client) markLiveSuccessful() {
	c.updateLifecycle(func(state *transferLifecycle) {
		state.FileTransferred = true
		state.Successful = true
	})
	c.quic.terminal.Store(true)
}

func (c *Client) startLiveSender(attempt *transferAttemptState) error {
	connection := c.connection(1)
	if connection == nil {
		return errors.New("live data connection is unavailable")
	}
	attempt.dataMu.Lock()
	if attempt.dataClosed {
		attempt.dataMu.Unlock()
		return errors.New("live data connection is closed")
	}
	attempt.dataWorkers.Add(1)
	attempt.dataMu.Unlock()
	go func() {
		defer attempt.dataWorkers.Done()
		raw := connection.Connection()
		if err := raw.SetWriteDeadline(time.Now().Add(liveDataStartTimeout)); err != nil {
			attempt.report(err)
			return
		}
		// Relay readiness pings and QUIC's prime frame are comm-framed. End
		// that phase explicitly before switching to the unchanged raw v1 codec.
		if err := connection.Send([]byte(liveDataMarker)); err != nil {
			attempt.report(fmt.Errorf("start live data: %w", err))
			return
		}
		if err := raw.SetDeadline(time.Time{}); err != nil {
			attempt.report(err)
			return
		}
		writer, err := stream.NewWriter(raw, c.live.key)
		if err != nil {
			attempt.report(err)
			return
		}
		source := io.Reader(c.live.input)
		if c.limiter != nil {
			source = &liveLimitedReader{client: c, input: source}
		}
		count, err := io.CopyBuffer(writer, source, make([]byte, stream.MaxPayloadSize))
		// A source error must abort the transport, never emit a successful FIN.
		if err == nil {
			err = writer.Close()
		}
		c.completeLiveData(attempt, count, err)
	}()
	return nil
}

func (c *Client) receiveLiveData(index int, connection *comm.Comm, attempt *transferAttemptState) {
	if index != 0 || c.live == nil {
		attempt.report(errors.New("live reception requires exactly one data connection"))
		return
	}
	select {
	case <-c.live.receiveReady:
	case <-attempt.ctx.Done():
		return
	}
	deadline := time.Now().Add(liveDataStartTimeout)
	for {
		frame, err := connection.ReceiveWithDeadlineLimit(deadline, len(liveDataMarker))
		if err != nil {
			attempt.report(fmt.Errorf("read live data start: %w", err))
			return
		}
		if bytes.Equal(frame, []byte{1}) {
			continue
		}
		if string(frame) != liveDataMarker {
			attempt.report(errors.New("invalid live data start marker"))
			return
		}
		break
	}
	raw := connection.Connection()
	if err := raw.SetDeadline(time.Time{}); err != nil {
		attempt.report(err)
		return
	}
	reader, err := stream.NewReader(raw, c.live.key)
	if err != nil {
		attempt.report(err)
		return
	}
	// Hide output's optional ReaderFrom shortcut so this buffer bounds copying.
	// Every write still waits for the reader's per-frame authentication.
	count, err := io.CopyBuffer(struct{ io.Writer }{c.live.output}, reader, make([]byte, stream.MaxPayloadSize))
	if err == nil {
		// Finish/flush the owned output before acknowledging successful receipt.
		err = c.live.closeOutput()
	}
	c.completeLiveData(attempt, count, err)
}

func (c *Client) completeLiveData(attempt *transferAttemptState, count int64, err error) {
	if err != nil {
		attempt.report(fmt.Errorf("live stream data: %w", err))
		return
	}
	select {
	case c.live.results <- liveStreamResult{bytes: count}:
	case <-attempt.ctx.Done():
	}
}

type liveLimitedReader struct {
	client *Client
	input  io.Reader
}

func (r *liveLimitedReader) Read(p []byte) (int, error) {
	n, err := r.input.Read(p)
	if n > 0 {
		if waitErr := r.client.limiter.WaitN(r.client.clientContext(), n); waitErr != nil {
			return 0, waitErr
		}
	}
	return n, err
}
