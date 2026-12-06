package croc

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/schollz/croc/v11/src/message"
)

const (
	quicTransportFeature  = "quic-transport-v1"
	selectedTransportQUIC = 3
)

type quicClientState struct {
	peerCapable   bool
	offerReceived bool
	offer         message.QUICOffer
}

func (c *Client) localQUICSupported() bool {
	if c.Options.OnlyLocal || c.Options.Transport == TransportRelay || c.Options.Transport == TransportDERP {
		return false
	}
	return true
}

func (c *Client) shouldUseQUIC() bool {
	return c.localQUICSupported() && c.quic.peerCapable
}

func (c *Client) sendQUICOffer(addrs []string, fingerprint string) error {
	if len(c.Key) == 0 {
		return errors.New("QUIC offer requires PAKE-encrypted channel")
	}
	conn := c.connection(0)
	if conn == nil {
		return errors.New("QUIC offer control connection is unavailable")
	}
	if len(addrs) == 0 || strings.TrimSpace(fingerprint) == "" {
		return errors.New("QUIC offer requires non-empty addrs and fingerprint")
	}
	payload, err := json.Marshal(message.QUICOffer{
		Addrs:       append([]string(nil), addrs...),
		Fingerprint: fingerprint,
	})
	if err != nil {
		return fmt.Errorf("marshal QUIC offer: %w", err)
	}
	return message.Send(conn, c.Key, message.Message{
		Type:  message.TypeQUICOffer,
		Bytes: payload,
	})
}

func (c *Client) processQUICOffer(m message.Message, _ *transferAttemptState) error {
	if len(c.Key) == 0 {
		return errors.New("QUIC offer requires PAKE-encrypted channel")
	}
	if c.Options.IsSender {
		return errors.New("sender rejected a QUIC offer from the receiver")
	}
	if !c.localQUICSupported() || !c.quic.peerCapable {
		return errors.New("QUIC offer received without negotiated quic-transport-v1 feature")
	}
	if c.quic.offerReceived {
		return errors.New("duplicate QUIC offer rejected")
	}
	var offer message.QUICOffer
	if err := json.Unmarshal(m.Bytes, &offer); err != nil {
		return fmt.Errorf("invalid QUIC offer payload: %w", err)
	}
	if len(offer.Addrs) == 0 || strings.TrimSpace(offer.Fingerprint) == "" {
		return errors.New("QUIC offer missing addrs or fingerprint")
	}
	c.quic.offerReceived = true
	c.quic.offer = offer
	return nil
}
