package quictransport

import (
	"net"
	"time"

	"github.com/quic-go/quic-go"
)

// streamConn bọc *quic.Stream và địa chỉ từ *quic.Conn để thỏa mãn interface net.Conn.
type streamConn struct {
	*quic.Stream
	localAddr  net.Addr
	remoteAddr net.Addr
}

// WrapStream chuyển đổi một *quic.Stream thành net.Conn chuẩn của Go.
func WrapStream(s *quic.Stream, conn *quic.Conn) net.Conn {
	return &streamConn{
		Stream:     s,
		localAddr:  conn.LocalAddr(),
		remoteAddr: conn.RemoteAddr(),
	}
}

func (c *streamConn) LocalAddr() net.Addr  { return c.localAddr }
func (c *streamConn) RemoteAddr() net.Addr { return c.remoteAddr }

func (c *streamConn) SetDeadline(t time.Time) error {
	return c.Stream.SetDeadline(t)
}

func (c *streamConn) SetReadDeadline(t time.Time) error {
	return c.Stream.SetReadDeadline(t)
}

func (c *streamConn) SetWriteDeadline(t time.Time) error {
	return c.Stream.SetWriteDeadline(t)
}