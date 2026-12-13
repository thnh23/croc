package croc

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// liveTestOutput records what ReceiveStream writes and signals each write, so
// a test can observe delivery while the sender's input is still open.
type liveTestOutput struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	wrote  chan struct{}
	closed bool
}

func newLiveTestOutput() *liveTestOutput {
	return &liveTestOutput{wrote: make(chan struct{}, 1)}
}

func (o *liveTestOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return 0, errors.New("write after close")
	}
	o.buf.Write(p)
	select {
	case o.wrote <- struct{}{}:
	default:
	}
	return len(p), nil
}

func (o *liveTestOutput) Close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.closed = true
	return nil
}

func (o *liveTestOutput) bytes() []byte {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]byte(nil), o.buf.Bytes()...)
}

// waitFor blocks until the output holds at least n bytes.
func (o *liveTestOutput) waitFor(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for len(o.bytes()) < n {
		select {
		case <-o.wrote:
		case <-deadline:
			t.Fatalf("receiver got %d bytes, want at least %d before timeout", len(o.bytes()), n)
		}
	}
}

// newLiveTestPair builds clients with the options croc stream uses.
func newLiveTestPair(t *testing.T, transport TransportMode, streamingReceiver bool) (*Client, *Client) {
	t.Helper()
	relay := startTestRelay(t, 1)
	secret := fmt.Sprintf("live-stream-test-%d", time.Now().UnixNano())
	base := Options{
		SharedSecret: secret, Debug: true, RelayAddress: relay.address, RelayPassword: "pass123",
		Curve: "p256", NoPrompt: true, DisableLocal: true, NoMultiplexing: true,
		DisableClipboard: true, NoCompress: true, NoUpdateCheck: true,
	}
	senderOpts := base
	senderOpts.IsSender, senderOpts.Streaming, senderOpts.Transport = true, true, transport
	senderOpts.RelayPorts = append([]string(nil), relay.allPorts...)
	receiverOpts := base
	receiverOpts.Streaming = streamingReceiver
	receiverOpts.OutDir = t.TempDir()
	sender, err := newTestClient(senderOpts)
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	receiver, err := newTestClient(receiverOpts)
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}
	return sender, receiver
}

func waitErr(t *testing.T, name string, ch <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(timeout):
		t.Fatalf("%s did not finish within %s", name, timeout)
		return nil
	}
}

func TestLiveStreamTransfer(t *testing.T) {
	for _, tc := range []struct {
		transport TransportMode
		selected  int32
	}{
		{TransportRelay, selectedTransportRelay},
		{TransportQUIC, selectedTransportQUIC},
	} {
		t.Run(string(tc.transport), func(t *testing.T) {
			sender, receiver := newLiveTestPair(t, tc.transport, true)
			input, inputWriter := io.Pipe()
			output := newLiveTestOutput()

			sendErr, recvErr := make(chan error, 1), make(chan error, 1)
			go func() { sendErr <- sender.SendStream(input) }()
			time.Sleep(100 * time.Millisecond)
			go func() { recvErr <- receiver.ReceiveStream(output) }()

			// The first bytes must reach the receiver while the source is still
			// open: that is what makes croc stream usable for live video.
			first := []byte("first frame\n")
			if _, err := inputWriter.Write(first); err != nil {
				t.Fatalf("write first chunk: %v", err)
			}
			output.waitFor(t, len(first), 20*time.Second)

			rest := make([]byte, 1<<20)
			if _, err := rand.Read(rest); err != nil {
				t.Fatal(err)
			}
			if _, err := inputWriter.Write(rest); err != nil {
				t.Fatalf("write payload: %v", err)
			}
			_ = inputWriter.Close()

			if err := waitErr(t, "SendStream", sendErr, 60*time.Second); err != nil {
				t.Fatalf("SendStream: %v", err)
			}
			if err := waitErr(t, "ReceiveStream", recvErr, 60*time.Second); err != nil {
				t.Fatalf("ReceiveStream: %v", err)
			}
			want := append(append([]byte(nil), first...), rest...)
			if got := output.bytes(); !bytes.Equal(got, want) {
				t.Fatalf("received %d bytes, want %d identical bytes", len(got), len(want))
			}
			if got := sender.selectedDataTransport.Load(); got != tc.selected {
				t.Fatalf("sender selectedDataTransport = %d, want %d", got, tc.selected)
			}
			if got := receiver.selectedDataTransport.Load(); got != tc.selected {
				t.Fatalf("receiver selectedDataTransport = %d, want %d", got, tc.selected)
			}
		})
	}
}

func TestLiveStreamEmptyInput(t *testing.T) {
	sender, receiver := newLiveTestPair(t, TransportRelay, true)
	input, inputWriter := io.Pipe()
	_ = inputWriter.Close()
	output := newLiveTestOutput()

	sendErr, recvErr := make(chan error, 1), make(chan error, 1)
	go func() { sendErr <- sender.SendStream(input) }()
	time.Sleep(100 * time.Millisecond)
	go func() { recvErr <- receiver.ReceiveStream(output) }()

	if err := waitErr(t, "SendStream", sendErr, 60*time.Second); err != nil {
		t.Fatalf("SendStream: %v", err)
	}
	if err := waitErr(t, "ReceiveStream", recvErr, 60*time.Second); err != nil {
		t.Fatalf("ReceiveStream: %v", err)
	}
	if got := output.bytes(); len(got) != 0 {
		t.Fatalf("received %d bytes from empty input", len(got))
	}
}

func TestLiveStreamRejectsFileReceiver(t *testing.T) {
	sender, receiver := newLiveTestPair(t, TransportRelay, false)
	input, inputWriter := io.Pipe()
	defer inputWriter.Close()

	sendErr, recvErr := make(chan error, 1), make(chan error, 1)
	go func() { sendErr <- sender.SendStream(input) }()
	time.Sleep(100 * time.Millisecond)
	go func() { recvErr <- receiver.Receive() }()

	// The sender sees that the receiver lacks stream-v1 and stops; the
	// receiver must fail too rather than save a partial file.
	err := waitErr(t, "SendStream", sendErr, 60*time.Second)
	if err == nil || !strings.Contains(err.Error(), "both peers") {
		t.Fatalf("SendStream to an ordinary receiver: err = %v, want the both-peers error", err)
	}
	if err := waitErr(t, "Receive", recvErr, 60*time.Second); err == nil {
		t.Fatal("ordinary Receive of a live stream succeeded")
	}
}

func TestLiveStreamAPIRequiresStreamingClient(t *testing.T) {
	plainSender, err := newTestClient(Options{IsSender: true, SharedSecret: "plain-sender-code", Curve: "p256"})
	if err != nil {
		t.Fatal(err)
	}
	if err := plainSender.SendStream(io.NopCloser(strings.NewReader("x"))); err == nil {
		t.Fatal("SendStream on a non-streaming client succeeded")
	}
	streamingReceiver, err := newTestClient(Options{Streaming: true, SharedSecret: "stream-receiver-code", Curve: "p256"})
	if err != nil {
		t.Fatal(err)
	}
	if err := streamingReceiver.SendStream(io.NopCloser(strings.NewReader("x"))); err == nil {
		t.Fatal("SendStream on a receiving client succeeded")
	}
	if err := streamingReceiver.ReceiveStream(nil); err == nil {
		t.Fatal("ReceiveStream without an output succeeded")
	}
}

func TestValidateLivePeer(t *testing.T) {
	both := []string{liveStreamFeature, liveStreamRequiredFeature}
	for _, tc := range []struct {
		name      string
		streaming bool
		features  []string
		wantErr   string
	}{
		{"stream peer to stream client", true, both, ""},
		{"plain peer to plain client", false, nil, ""},
		{"capable but not live peer to plain client", false, []string{liveStreamFeature}, ""},
		{"stream client needs a live peer", true, []string{liveStreamFeature}, "both peers"},
		{"stream client with old peer", true, nil, "both peers"},
		{"plain client with live sender", false, both, "croc stream <code>"},
		{"required without capability", false, []string{liveStreamRequiredFeature}, "without stream-v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Client{Options: Options{Streaming: tc.streaming}}
			err := c.validateLivePeer(tc.features)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.wantErr)
			}
		})
	}
}
