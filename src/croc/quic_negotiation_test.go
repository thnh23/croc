package croc

import (
	"context"
	"encoding/json"
	"net"
	"reflect"
	"testing"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/message"
)

func TestParseTransportModeQUIC(t *testing.T) {
	for _, raw := range []string{"quic", " QUIC ", "Quic"} {
		mode, err := ParseTransportMode(raw)
		if err != nil {
			t.Fatalf("ParseTransportMode(%q) error = %v", raw, err)
		}
		if mode != TransportQUIC {
			t.Fatalf("ParseTransportMode(%q) = %q, want %q", raw, mode, TransportQUIC)
		}
	}
	effective, downgraded, err := ResolveTransportMode("quic")
	if err != nil {
		t.Fatalf("ResolveTransportMode(quic) error = %v", err)
	}
	if downgraded || effective != TransportQUIC {
		t.Fatalf("ResolveTransportMode(quic) = (%q, %v), want (%q, false)", effective, downgraded, TransportQUIC)
	}
}

func TestQUICPAKEFeatures(t *testing.T) {
	senderQUIC := &Client{Options: Options{IsSender: true, Transport: TransportQUIC}}
	if got := senderQUIC.pakeFeatures(); !supportsFeature(got, quicTransportFeature) || supportsFeature(got, tailcatFeature) {
		t.Fatalf("senderQUIC features = %v, want %q and no %q", got, quicTransportFeature, tailcatFeature)
	}

	senderAuto := &Client{Options: Options{IsSender: true, Transport: TransportAuto}}
	if got := senderAuto.pakeFeatures(); !supportsFeature(got, quicTransportFeature) {
		t.Fatalf("senderAuto features = %v, want %q", got, quicTransportFeature)
	}

	receiverAuto := &Client{Options: Options{IsSender: false, Transport: TransportAuto}}
	if got := receiverAuto.pakeFeatures(); !supportsFeature(got, quicTransportFeature) {
		t.Fatalf("receiverAuto features = %v, want %q", got, quicTransportFeature)
	}

	for _, tc := range []struct {
		name string
		opts Options
	}{
		{name: "relay", opts: Options{IsSender: true, Transport: TransportRelay}},
		{name: "derp", opts: Options{IsSender: true, Transport: TransportDERP}},
		{name: "only-local", opts: Options{IsSender: true, Transport: TransportAuto, OnlyLocal: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Client{Options: tc.opts}
			if got := c.pakeFeatures(); supportsFeature(got, quicTransportFeature) {
				t.Fatalf("features = %v, did not expect %q", got, quicTransportFeature)
			}
		})
	}
}

func TestQUICPeerWithoutFeatureUsesRelayTCP(t *testing.T) {
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()

	var relayOpened bool
	sender := &Client{
		Options:            Options{IsSender: true, Transport: TransportQUIC, RelayPorts: []string{"9010", "9011"}},
		Key:                make([]byte, 32),
		peerInlineMetadata: true,
		stop:               newStop(context.Background()),
		conn:               []*comm.Comm{comm.New(local)},
		quic:               quicClientState{peerCapable: false},
		relayDataOpen: func(_ *transferAttemptState, indices []int, receive bool) error {
			relayOpened = true
			if receive {
				t.Fatal("sender opened relay channels in receive mode")
			}
			if len(indices) == 0 {
				t.Fatal("expected non-empty relay port indices")
			}
			return nil
		},
	}
	if sender.shouldUseQUIC() {
		t.Fatal("shouldUseQUIC() = true when peer lacks quic-transport-v1")
	}

	attempt := newTailcatTestAttempt(sender.conn[0])
	if err := sender.activateSecureChannel(attempt); err != nil {
		t.Fatalf("activateSecureChannel() error = %v", err)
	}
	if !relayOpened {
		t.Fatal("expected relay TCP channels to be opened when peer lacks quic-transport-v1")
	}
	if got := sender.selectedDataTransport.Load(); got != selectedTransportRelay {
		t.Fatalf("selectedDataTransport = %d, want %d (relay)", got, selectedTransportRelay)
	}
}

func TestQUICOfferRequiresPAKEEncryption(t *testing.T) {
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()

	unencryptedSender := &Client{
		Options: Options{IsSender: true, Transport: TransportQUIC},
		conn:    []*comm.Comm{comm.New(local)},
	}
	if err := unencryptedSender.sendQUICOffer([]string{"127.0.0.1:12345"}, "deadbeef"); err == nil {
		t.Fatal("sendQUICOffer() succeeded without PAKE key")
	}

	unencryptedReceiver := &Client{
		Options: Options{IsSender: false, Transport: TransportAuto},
		quic:    quicClientState{peerCapable: true},
	}
	rawOffer, err := json.Marshal(message.QUICOffer{Addrs: []string{"127.0.0.1:12345"}, Fingerprint: "deadbeef"})
	if err != nil {
		t.Fatal(err)
	}
	unencryptedPayload, err := message.Encode(nil, message.Message{Type: message.TypeQUICOffer, Bytes: rawOffer})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unencryptedReceiver.processMessage(unencryptedPayload, nil); err == nil {
		t.Fatal("processMessage() accepted unencrypted TypeQUICOffer")
	}

	pakeKey := []byte("0123456789abcdef0123456789abcdef")
	sender := &Client{
		Options: Options{IsSender: true, Transport: TransportQUIC},
		Key:     pakeKey,
		conn:    []*comm.Comm{comm.New(local)},
	}
	receiver := &Client{
		Options: Options{IsSender: false, Transport: TransportAuto},
		Key:     pakeKey,
		quic:    quicClientState{peerCapable: true},
	}
	wantAddrs := []string{"192.168.1.10:42424", "203.0.113.5:42424"}
	wantFingerprint := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	errCh := make(chan error, 1)
	go func() {
		errCh <- sender.sendQUICOffer(wantAddrs, wantFingerprint)
	}()

	frame, err := comm.New(remote).Receive()
	if err != nil {
		t.Fatalf("receive encrypted offer frame: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("sendQUICOffer() error = %v", err)
	}

	// Verify the wire frame cannot be decoded without the PAKE key.
	if _, err := message.Decode(nil, frame); err == nil {
		t.Fatal("wire TypeQUICOffer decoded without PAKE key")
	}

	if _, err := receiver.processMessage(frame, nil); err != nil {
		t.Fatalf("processMessage(encrypted TypeQUICOffer) error = %v", err)
	}
	if !receiver.quic.offerReceived {
		t.Fatal("receiver.quic.offerReceived = false, want true")
	}
	if !reflect.DeepEqual(receiver.quic.offer.Addrs, wantAddrs) || receiver.quic.offer.Fingerprint != wantFingerprint {
		t.Fatalf("receiver.quic.offer = %+v, want addrs=%v fingerprint=%q", receiver.quic.offer, wantAddrs, wantFingerprint)
	}
	// Duplicate offer must be rejected.
	if _, err := receiver.processMessage(frame, nil); err == nil {
		t.Fatal("processMessage() accepted duplicate TypeQUICOffer")
	}
}
