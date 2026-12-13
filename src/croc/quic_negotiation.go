package croc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/quictransport"
	"github.com/schollz/croc/v11/src/utils"
)

const (
	quicTransportFeature  = "quic-transport-v1"
	quicRequiredFeature   = "quic-transport-required-v1"
	selectedTransportQUIC = 3
	quicSetupTimeout      = 15 * time.Second
	quicFallbackTimeout   = 3 * time.Second
	defaultQUICStreams    = 4
)

type quicClientState struct {
	peerCapable   bool
	peerRequired  bool
	offerReceived bool
	offer         message.QUICOffer
	terminal      atomic.Bool
	sessionMu     sync.Mutex
	session       *quictransport.Session
	listener      *quictransport.Listener
}

type quicPendingResult struct {
	session *quictransport.Session
	conns   []net.Conn
	err     error
}

type quicAttemptState struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	ready  chan struct{}
	once   sync.Once
	result quicPendingResult
	closed bool
	taken  bool
}

func (a *transferAttemptState) beginQUICDial(parent context.Context) (context.Context, context.CancelFunc) {
	if a == nil {
		return context.WithCancel(parent)
	}
	a.quic.mu.Lock()
	defer a.quic.mu.Unlock()
	if a.quic.ready == nil {
		a.quic.ready = make(chan struct{})
	}
	ctx, cancel := context.WithCancel(parent)
	a.quic.cancel = cancel
	return ctx, cancel
}

func (a *transferAttemptState) finishQUICDial(res quicPendingResult) {
	if a == nil {
		if res.session != nil {
			_ = res.session.Close()
		}
		return
	}
	a.quic.mu.Lock()
	if a.quic.closed || a.quic.taken {
		a.quic.mu.Unlock()
		closeNetConns(res.conns)
		if res.session != nil {
			_ = res.session.Close()
		}
		return
	}
	a.quic.result = res
	if a.quic.ready == nil {
		a.quic.ready = make(chan struct{})
	}
	a.quic.once.Do(func() { close(a.quic.ready) })
	a.quic.mu.Unlock()
}

func (a *transferAttemptState) quicDialReady() <-chan struct{} {
	if a == nil {
		return nil
	}
	a.quic.mu.Lock()
	defer a.quic.mu.Unlock()
	if a.quic.ready == nil {
		a.quic.ready = make(chan struct{})
	}
	return a.quic.ready
}

func (a *transferAttemptState) takeQUICPending() quicPendingResult {
	if a == nil {
		return quicPendingResult{err: errors.New("missing transfer attempt state")}
	}
	a.quic.mu.Lock()
	defer a.quic.mu.Unlock()
	if a.quic.taken {
		return quicPendingResult{err: errors.New("QUIC session already consumed")}
	}
	a.quic.taken = true
	res := a.quic.result
	a.quic.result = quicPendingResult{}
	return res
}

func (a *transferAttemptState) closeQUICPending() {
	if a == nil {
		return
	}
	a.quic.mu.Lock()
	a.quic.closed = true
	cancel := a.quic.cancel
	a.quic.cancel = nil
	res := a.quic.result
	a.quic.result = quicPendingResult{}
	if a.quic.ready != nil {
		a.quic.once.Do(func() { close(a.quic.ready) })
	}
	a.quic.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	closeNetConns(res.conns)
	if res.session != nil {
		_ = res.session.Close()
	}
}

func closeNetConns(conns []net.Conn) {
	for _, conn := range conns {
		if conn != nil {
			_ = conn.Close()
		}
	}
}

func (c *Client) quicStreamCount() int {
	if c.Options.NoMultiplexing {
		return 1
	}
	if n := len(c.Options.RelayPorts); n > 0 {
		return min(n, 8)
	}
	return defaultQUICStreams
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

func (c *Client) quicFallbackAllowed() bool {
	if c.Options.IsSender {
		return c.Options.Transport == TransportAuto
	}
	return !c.quic.peerRequired
}

func (c *Client) quicAttemptTimeout() time.Duration {
	if c.quicFallbackTimeoutOverride > 0 {
		return c.quicFallbackTimeoutOverride
	}
	if c.quicFallbackAllowed() {
		return quicFallbackTimeout
	}
	return quicSetupTimeout
}

func (c *Client) quicSelectionReason() string {
	if c.Options.Transport == TransportAuto {
		return "auto mode prioritized QUIC"
	}
	return "explicit --transport quic"
}

func (c *Client) selectRelayAfterQUICFailure(stage string, err error, attempt *transferAttemptState) error {
	log.Debugf("transport selected: relay (reason: QUIC %s failed: %v)", stage, err)
	if sendErr := message.Send(c.connection(0), c.Key, message.Message{
		Type:    message.TypeTransportSelect,
		Message: string(TransportRelay),
	}); sendErr != nil {
		return fmt.Errorf("quic fallback transport select: %w", sendErr)
	}
	return c.activateRelayDataChannels(attempt)
}

func (c *Client) closeQUICSession() {
	c.quic.sessionMu.Lock()
	sess := c.quic.session
	ln := c.quic.listener
	c.quic.session = nil
	c.quic.listener = nil
	c.quic.sessionMu.Unlock()
	if sess != nil {
		_ = sess.Close()
	}
	if ln != nil {
		_ = ln.Close()
	}
}

func quicOfferAddrs(listenAddr net.Addr, externalIP string) []string {
	udpAddr, ok := listenAddr.(*net.UDPAddr)
	if !ok || udpAddr.Port == 0 {
		return nil
	}
	port := strconv.Itoa(udpAddr.Port)
	seen := make(map[string]struct{})
	var addrs []string
	addHost := func(host string) {
		host = strings.TrimSpace(host)
		if host == "" {
			return
		}
		ip := net.ParseIP(host)
		if ip != nil && ip.IsUnspecified() {
			return
		}
		target := net.JoinHostPort(host, port)
		if _, exists := seen[target]; exists {
			return
		}
		seen[target] = struct{}{}
		addrs = append(addrs, target)
	}

	if localIPs, err := utils.GetLocalIPs(); err == nil {
		for _, ip := range localIPs {
			if parsed := net.ParseIP(ip); parsed != nil && parsed.To4() != nil {
				addHost(ip)
			}
		}
	}
	if parsed := net.ParseIP(externalIP); parsed != nil && parsed.To4() != nil {
		addHost(externalIP)
	}
	addHost("127.0.0.1")
	return addrs
}

func (c *Client) sendQUICOffer(addrs []string, fingerprint string) error {
	return c.sendQUICOfferWithStreams(addrs, fingerprint, c.quicStreamCount())
}

func (c *Client) sendQUICOfferWithStreams(addrs []string, fingerprint string, streamCount int) error {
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
		Num:   streamCount,
		Bytes: payload,
	})
}

func (c *Client) installQUICSession(session *quictransport.Session, listener *quictransport.Listener, conns []net.Conn, attempt *transferAttemptState) error {
	if session == nil || len(conns) == 0 || (c.Options.Streaming && len(conns) != 1) {
		closeNetConns(conns)
		if session != nil {
			_ = session.Close()
		}
		if listener != nil {
			_ = listener.Close()
		}
		return errors.New("cannot install QUIC session: expected data connections (exactly one for a live stream)")
	}
	c.closeQUICSession()
	c.quic.sessionMu.Lock()
	c.quic.session = session
	c.quic.listener = listener
	c.quic.sessionMu.Unlock()
	c.quic.terminal.Store(false)
	c.selectedDataTransport.Store(selectedTransportQUIC)
	c.replaceDataConnections(conns)
	if !c.Options.IsSender {
		for i := range conns {
			c.startReceiveData(i, c.connection(i+1), attempt)
		}
	}
	return nil
}

func (c *Client) activateQUICSender(attempt *transferAttemptState) error {
	ln, fingerprint, err := quictransport.Listen(":0")
	if err != nil {
		if c.quicFallbackAllowed() {
			return c.selectRelayAfterQUICFailure("listen", err, attempt)
		}
		return fmt.Errorf("quic listen: %w", err)
	}
	addrs := quicOfferAddrs(ln.Addr(), c.ExternalIP)
	streamCount := c.quicStreamCount()
	if err := c.sendQUICOfferWithStreams(addrs, fingerprint, streamCount); err != nil {
		_ = ln.Close()
		return err
	}

	setupCtx, cancel := context.WithTimeout(c.stop.ctx, c.quicAttemptTimeout())
	defer cancel()

	winCh := make(chan *quictransport.Session, 1)
	acceptErrCh := make(chan error, 1)
	go func() {
		for {
			candidate, acceptErr := ln.Accept(setupCtx)
			if acceptErr != nil {
				select {
				case acceptErrCh <- acceptErr:
				default:
				}
				return
			}
			go func(cand *quictransport.Session) {
				helloCtx, helloCancel := context.WithTimeout(setupCtx, quictransport.DefaultDialTimeout)
				hello, helloErr := cand.AcceptStream(helloCtx)
				if helloErr == nil {
					var ack [1]byte
					n, readErr := hello.Read(ack[:])
					if n > 0 {
						helloErr = nil
					} else {
						helloErr = readErr
					}
					_ = hello.Close()
				}
				helloCancel()
				if helloErr != nil {
					_ = cand.Close()
					return
				}
				select {
				case winCh <- cand:
				default:
					_ = cand.Close()
				}
			}(candidate)
		}
	}()

	var sess *quictransport.Session
	select {
	case sess = <-winCh:
	case acceptErr := <-acceptErrCh:
		_ = ln.Close()
		if c.quicFallbackAllowed() {
			return c.selectRelayAfterQUICFailure("accept", acceptErr, attempt)
		}
		return fmt.Errorf("quic accept: %w", acceptErr)
	case <-setupCtx.Done():
		_ = ln.Close()
		if c.quicFallbackAllowed() && c.stop.ctx.Err() == nil {
			return c.selectRelayAfterQUICFailure("handshake timeout", setupCtx.Err(), attempt)
		}
		return fmt.Errorf("quic accept: %w", setupCtx.Err())
	}

	conns := make([]net.Conn, 0, streamCount)
	for i := 0; i < streamCount; i++ {
		st, err := sess.OpenStream(setupCtx)
		if err != nil {
			closeNetConns(conns)
			_ = sess.Close()
			_ = ln.Close()
			if c.quicFallbackAllowed() {
				return c.selectRelayAfterQUICFailure("open stream", err, attempt)
			}
			return fmt.Errorf("quic open stream %d: %w", i, err)
		}
		// Materialize the QUIC stream on the wire immediately so the receiver's
		// AcceptStream returns before receiveData waits for chunk frames.
		if err := comm.New(st).Send([]byte{1}); err != nil {
			_ = st.Close()
			closeNetConns(conns)
			_ = sess.Close()
			_ = ln.Close()
			if c.quicFallbackAllowed() {
				return c.selectRelayAfterQUICFailure("prime stream", err, attempt)
			}
			return fmt.Errorf("quic prime stream %d: %w", i, err)
		}
		conns = append(conns, st)
	}

	if err := message.Send(c.connection(0), c.Key, message.Message{
		Type:    message.TypeTransportSelect,
		Message: string(TransportQUIC),
	}); err != nil {
		closeNetConns(conns)
		_ = sess.Close()
		_ = ln.Close()
		return err
	}

	log.Debugf("transport selected: quic (reason: %s, streams=%d)", c.quicSelectionReason(), len(conns))
	if err := c.installQUICSession(sess, ln, conns, attempt); err != nil {
		return err
	}
	return c.finishDataTransportActivation()
}

func (c *Client) processQUICOffer(m message.Message, attempt *transferAttemptState) error {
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

	if attempt == nil {
		return nil
	}
	streamCount := m.Num
	if streamCount <= 0 {
		streamCount = c.quicStreamCount()
	}
	dialCtx, cancel := attempt.beginQUICDial(c.stop.ctx)
	dialFn := c.quicDial
	if dialFn == nil {
		dialFn = quictransport.Dial
	}
	dialTimeout := c.quicAttemptTimeout()
	go func() {
		defer cancel()
		sess, err := dialFn(dialCtx, offer.Addrs, offer.Fingerprint, dialTimeout)
		if err != nil {
			log.Debugf("quic dial failed: %v", err)
			attempt.finishQUICDial(quicPendingResult{err: fmt.Errorf("quic dial: %w", err)})
			return
		}
		acceptCtx, acceptCancel := context.WithTimeout(dialCtx, dialTimeout)
		defer acceptCancel()
		hello, err := sess.OpenStream(acceptCtx)
		if err != nil {
			_ = sess.Close()
			attempt.finishQUICDial(quicPendingResult{err: fmt.Errorf("quic open hello stream: %w", err)})
			return
		}
		if _, err := hello.Write([]byte{1}); err != nil {
			_ = hello.Close()
			_ = sess.Close()
			attempt.finishQUICDial(quicPendingResult{err: fmt.Errorf("quic write hello stream: %w", err)})
			return
		}
		_ = hello.Close()
		conns := make([]net.Conn, 0, streamCount)
		for i := 0; i < streamCount; i++ {
			st, err := sess.AcceptStream(acceptCtx)
			if err != nil {
				closeNetConns(conns)
				_ = sess.Close()
				attempt.finishQUICDial(quicPendingResult{err: fmt.Errorf("quic accept stream %d: %w", i, err)})
				return
			}
			conns = append(conns, st)
		}
		attempt.finishQUICDial(quicPendingResult{session: sess, conns: conns})
	}()
	return nil
}

func (c *Client) selectQUICTransportReceiver(attempt *transferAttemptState) error {
	if !c.quic.offerReceived {
		return errors.New("QUIC selected without a prior QUIC offer")
	}
	ready := attempt.quicDialReady()
	if ready != nil {
		timer := time.NewTimer(quicSetupTimeout)
		defer timer.Stop()
		select {
		case <-ready:
		case <-timer.C:
			attempt.closeQUICPending()
			return errors.New("timed out waiting for QUIC connection")
		case <-c.stop.ctx.Done():
			attempt.closeQUICPending()
			return c.stop.ctx.Err()
		}
	}
	res := attempt.takeQUICPending()
	if res.err != nil {
		return res.err
	}
	log.Debugf("transport selected: quic (reason: peer selected QUIC, streams=%d)", len(res.conns))
	if err := c.installQUICSession(res.session, nil, res.conns, attempt); err != nil {
		return err
	}
	return c.finishDataTransportActivation()
}
