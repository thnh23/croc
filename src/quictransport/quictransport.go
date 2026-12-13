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
	// DefaultDialTimeout là thời gian tối đa Dial chờ một kết nối QUIC khi
	// timeout truyền vào không dương. Hết thời gian này croc chuyển về relay TCP.
	DefaultDialTimeout = 3 * time.Second

	udpSocketBufferSize = 4 * 1024 * 1024
)

func configureUDPBuffers(conn *net.UDPConn) {
	_ = conn.SetReadBuffer(udpSocketBufferSize)
	_ = conn.SetWriteBuffer(udpSocketBufferSize)
}

// Session là một kết nối QUIC đã xác thực giữa hai peer croc. Mỗi stream mở
// trên Session được trả về dưới dạng net.Conn để dùng lại comm.New và luồng
// sendData/receiveData sẵn có. Session do Dial tạo sở hữu UDP socket của nó;
// Session do Listener.Accept tạo dùng chung socket của Listener.
type Session struct {
	conn      *quic.Conn
	transport *quic.Transport
	udpConn   *net.UDPConn
	closeOnce sync.Once
}

// OpenStream mở một stream hai chiều mới và chờ đến khi peer cho phép mở
// thêm stream hoặc ctx bị hủy.
func (s *Session) OpenStream(ctx context.Context) (net.Conn, error) {
	st, err := s.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return WrapStream(st, s.conn), nil
}

// AcceptStream chờ stream tiếp theo do peer mở. Peer chỉ thấy stream sau khi
// bên mở đã ghi ít nhất một byte.
func (s *Session) AcceptStream(ctx context.Context) (net.Conn, error) {
	st, err := s.conn.AcceptStream(ctx)
	if err != nil {
		return nil, err
	}
	return WrapStream(st, s.conn), nil
}

// RemoteAddr trả về địa chỉ UDP của peer.
func (s *Session) RemoteAddr() net.Addr {
	return s.conn.RemoteAddr()
}

// Close đóng kết nối QUIC rồi đến UDP socket mà Session sở hữu. Gọi nhiều lần
// là an toàn; chỉ lỗi của lần đầu được trả về.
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

// Listener nhận kết nối QUIC trên một UDP socket, xuất trình chứng chỉ TLS tự
// ký tạm thời mà fingerprint của nó được gửi cho peer qua kênh PAKE.
type Listener struct {
	ln        *quic.Listener
	transport *quic.Transport
	udpConn   *net.UDPConn
	closeOnce sync.Once
}

// Listen mở UDP socket tại listenAddr (ví dụ ":0"), sinh chứng chỉ tạm thời
// và bắt đầu nhận kết nối QUIC. Giá trị trả về thứ hai là fingerprint SHA-256
// (hex) của chứng chỉ; bên nhận phải truyền đúng giá trị này cho Dial.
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

// Addr trả về địa chỉ UDP cục bộ thật của Listener, kể cả cổng được cấp khi
// listenAddr dùng cổng 0.
func (l *Listener) Addr() net.Addr {
	return l.udpConn.LocalAddr()
}

// Accept chờ kết nối QUIC tiếp theo đã qua bắt tay TLS.
func (l *Listener) Accept(ctx context.Context) (*Session, error) {
	conn, err := l.ln.Accept(ctx)
	if err != nil {
		return nil, err
	}
	return &Session{conn: conn}, nil
}

// Close dừng nhận kết nối và đóng UDP socket. Gọi nhiều lần là an toàn.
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

// Dial quay số song song tới mọi địa chỉ trong addrs (IP LAN, IP public…) từ
// một UDP socket dùng chung và trả về kết nối đầu tiên bắt tay thành công;
// các nhánh còn lại bị hủy. Chứng chỉ của peer phải có SHA-256 bằng
// expectedFingerprint. Nếu không nhánh nào thành công trong timeout (mặc định
// DefaultDialTimeout), Dial trả về lỗi gộp của mọi nhánh để croc chuyển về
// relay TCP.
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
