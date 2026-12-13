package quictransport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

const (
	DefaultDialTimeout = 3 * time.Second

	udpSocketBufferSize = 4 * 1024 * 1024
)

func configureUDPBuffers(conn *net.UDPConn) {
	_ = conn.SetReadBuffer(udpSocketBufferSize)
	_ = conn.SetWriteBuffer(udpSocketBufferSize)
}

type Session struct {
	conn      *quic.Conn
	transport *quic.Transport
	udpConn   *net.UDPConn
	closeOnce sync.Once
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

func (s *Session) RemoteAddr() net.Addr {
	return s.conn.RemoteAddr()
}

func (s *Session) Close() error {
	var firstErr error
	s.closeOnce.Do(func() {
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
	})
	return firstErr
}

type Listener struct {
	ln        *quic.Listener
	transport *quic.Transport
	udpConn   *net.UDPConn
	closeOnce sync.Once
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
	configureUDPBuffers(udpConn)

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
	var firstErr error
	l.closeOnce.Do(func() {
		if l.ln != nil {
			if err := l.ln.Close(); err != nil {
				firstErr = err
			}
		}
		if l.transport != nil {
			if err := l.transport.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if l.udpConn != nil {
			if err := l.udpConn.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

func Dial(ctx context.Context, addrs []string, expectedFingerprint string, timeout time.Duration) (*Session, error) {
	if len(addrs) == 0 {
		return nil, errors.New("quictransport: no target addresses provided")
	}
	if timeout <= 0 {
		timeout = DefaultDialTimeout
	}

	// Lọc trùng lặp và phân giải địa chỉ UDP trước khi mở socket
	seen := make(map[string]struct{}, len(addrs))
	var targets []*net.UDPAddr
	var resolveErrs []error
	for _, raw := range addrs {
		if raw == "" {
			continue
		}
		if _, exists := seen[raw]; exists {
			continue
		}
		seen[raw] = struct{}{}

		rAddr, err := net.ResolveUDPAddr("udp", raw)
		if err != nil {
			resolveErrs = append(resolveErrs, fmt.Errorf("%s: %w", raw, err))
			continue
		}
		targets = append(targets, rAddr)
	}

	if len(targets) == 0 {
		return nil, fmt.Errorf("quictransport: no valid UDP addresses: %w", errors.Join(resolveErrs...))
	}

	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return nil, err
	}
	configureUDPBuffers(udpConn)

	tr := &quic.Transport{Conn: udpConn}
	tlsCfg := ClientTLSConfigWithPinning(expectedFingerprint)
	quicCfg := &quic.Config{
		MaxIdleTimeout:  15 * time.Second,
		KeepAlivePeriod: 5 * time.Second,
	}

	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	type dialResult struct {
		conn *quic.Conn
		err  error
	}

	resCh := make(chan dialResult, len(targets))
	var wg sync.WaitGroup

	for _, target := range targets {
		wg.Add(1)
		go func(rAddr *net.UDPAddr) {
			defer wg.Done()
			conn, err := tr.Dial(dialCtx, rAddr, tlsCfg, quicCfg)
			if err != nil {
				resCh <- dialResult{err: fmt.Errorf("%s: %w", rAddr.String(), err)}
				return
			}
			// Gửi kết nối thắng cuộc; nếu đã có nhánh khác thắng trước thì đóng kết nối thừa
			select {
			case resCh <- dialResult{conn: conn}:
			default:
				_ = conn.CloseWithError(0, "superseded by faster dial")
			}
		}(target)
	}

	// Đóng resCh sau khi toàn bộ goroutine quay số kết thúc để tránh rò rỉ
	go func() {
		wg.Wait()
		close(resCh)
	}()

	var dialErrs []error
	for res := range resCh {
		if res.err == nil && res.conn != nil {
			cancel() // Hủy ngay các nhánh quay số còn lại
			return &Session{
				conn:      res.conn,
				transport: tr,
				udpConn:   udpConn,
			}, nil
		}
		dialErrs = append(dialErrs, res.err)
	}

	// Toàn bộ địa chỉ đều thất bại -> giải phóng tài nguyên
	_ = tr.Close()
	_ = udpConn.Close()
	return nil, fmt.Errorf("quictransport: all dial attempts failed: %w", errors.Join(append(resolveErrs, dialErrs...)...))
}
