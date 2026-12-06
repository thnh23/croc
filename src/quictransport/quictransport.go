package quictransport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/quic-go/quic-go"
)

const DefaultDialTimeout = 3 * time.Second

type Session struct {
	conn      *quic.Conn
	transport *quic.Transport
	udpConn   *net.UDPConn
}
	
func (s *Session) OpenStream(ctx context.Context) (net.Conn, error) {
	st, err := s.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return WrapStream(st, s.conn), nil
}

func (s *Session) AcceptStream(ctx context.Context) (net.Conn, error) {
	st, err := s.conn.AcceptStream(ctx)
	if err != nil {
		return nil, err
	}
	return WrapStream(st, s.conn), nil
}

func (s *Session) Close() error {
	var firstErr error
	if s.conn != nil {
		if err := s.conn.CloseWithError(0, "normal close"); err != nil {
			firstErr = err
		}
	}
	if s.transport != nil {
		if err := s.transport.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.udpConn != nil {
		if err := s.udpConn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type Listener struct {
	ln        *quic.Listener
	transport *quic.Transport
	udpConn   *net.UDPConn
}

func Listen(listenAddr string) (*Listener, string, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", listenAddr)
	if err != nil {
		return nil, "", err
	}
	udpConn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, "", err
	}

	tlsCfg, fingerprint, err := GenerateEphemeralTLS()
	if err != nil {
		_ = udpConn.Close()
		return nil, "", err
	}

	tr := &quic.Transport{Conn: udpConn}
	quicCfg := &quic.Config{
		MaxIdleTimeout:  15 * time.Second,
		KeepAlivePeriod: 5 * time.Second,
	}

	ln, err := tr.Listen(tlsCfg, quicCfg)
	if err != nil {
		_ = tr.Close()
		_ = udpConn.Close()
		return nil, "", err
	}

	return &Listener{ln: ln, transport: tr, udpConn: udpConn}, fingerprint, nil
}

func (l *Listener) Addr() net.Addr {
	return l.udpConn.LocalAddr()
}

func (l *Listener) Accept(ctx context.Context) (*Session, error) {
	conn, err := l.ln.Accept(ctx)
	if err != nil {
		return nil, err
	}
	return &Session{conn: conn}, nil
}

func (l *Listener) Close() error {
	_ = l.ln.Close()
	_ = l.transport.Close()
	return l.udpConn.Close()
}

func Dial(ctx context.Context, addrs []string, expectedFingerprint string, timeout time.Duration) (*Session, error) {
	if len(addrs) == 0 {
		return nil, errors.New("quictransport: no target addresses provided")
	}
	if timeout <= 0 {
		timeout = DefaultDialTimeout
	}

	rAddr, err := net.ResolveUDPAddr("udp", addrs[0])
	if err != nil {
		return nil, err
	}

	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return nil, err
	}

	tr := &quic.Transport{Conn: udpConn}
	tlsCfg := ClientTLSConfigWithPinning(expectedFingerprint)
	quicCfg := &quic.Config{
		MaxIdleTimeout:  15 * time.Second,
		KeepAlivePeriod: 5 * time.Second,
	}

	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := tr.Dial(dialCtx, rAddr, tlsCfg, quicCfg)
	if err != nil {
		_ = tr.Close()
		_ = udpConn.Close()
		return nil, fmt.Errorf("quictransport: dial %s failed: %w", addrs[0], err)
	}

	return &Session{
		conn:      conn,
		transport: tr,
		udpConn:   udpConn,
	}, nil
}
