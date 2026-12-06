package quictransport

import (
	"bytes"
	"context"
	"crypto/rand"
	"runtime"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
)

func TestT1_2_CertPinningAndComm1000Frames(t *testing.T) {
	ln, fp, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Kiểm tra sai fingerprint -> phải bị từ chối
	_, err = Dial(ctx, []string{ln.Addr().String()}, "0000deadbeef1234", 1*time.Second)
	if err == nil {
		t.Fatal("expected connection with wrong fingerprint to fail, but succeeded")
	}

	// 2. Kiểm tra đúng fingerprint + comm.New(streamConn) gửi/nhận 1000 khung 32 KB
	const numFrames = 1000
	const frameSize = 32 * 1024
	expectedFrame := make([]byte, frameSize)
	if _, err := rand.Read(expectedFrame); err != nil {
		t.Fatalf("rand.Read failed: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		sess, err := ln.Accept(ctx)
		if err != nil {
			errCh <- err
			return
		}
		defer sess.Close()

		streamConn, err := sess.AcceptStream(ctx)
		if err != nil {
			errCh <- err
			return
		}
		defer streamConn.Close()

		c := comm.New(streamConn)
		for i := 0; i < numFrames; i++ {
			data, err := c.Receive()
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(data, expectedFrame) {
				errCh <- bytes.ErrTooLarge
				return
			}
		}
		errCh <- nil
	}()

	clientSess, err := Dial(ctx, []string{ln.Addr().String()}, fp, 3*time.Second)
	if err != nil {
		t.Fatalf("Dial with valid fingerprint failed: %v", err)
	}
	defer clientSess.Close()

	clientConn, err := clientSess.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream failed: %v", err)
	}
	defer clientConn.Close()

	clientComm := comm.New(clientConn)
	for i := 0; i < numFrames; i++ {
		if err := clientComm.Send(expectedFrame); err != nil {
			t.Fatalf("comm.Send failed at frame %d: %v", i, err)
		}
	}

	if err := <-errCh; err != nil {
		t.Fatalf("server failed verification: %v", err)
	}
}

func TestT1_3_ParallelDialWinnerAndTimeout(t *testing.T) {
	// Tạo 1 listener thật và 1 cổng UDP chết (không có server lắng nghe)
	deadLn, _, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("dead Listen failed: %v", err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close() // Đóng ngay để tạo địa chỉ không phản hồi

	liveLn, fp, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("live Listen failed: %v", err)
	}
	defer liveLn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	accepted := make(chan struct{})
	go func() {
		sess, err := liveLn.Accept(ctx)
		if err == nil {
			close(accepted)
			_ = sess.Close()
		}
	}()

	// Truyền địa chỉ chết trước, địa chỉ sống sau -> Dial song song phải thắng nhanh < 1s
	start := time.Now()
	sess, err := Dial(ctx, []string{deadAddr, "127.0.0.1:1", liveLn.Addr().String()}, fp, 3*time.Second)
	if err != nil {
		t.Fatalf("Parallel Dial failed: %v", err)
	}
	elapsed := time.Since(start)
	defer sess.Close()

	if elapsed > 1500*time.Millisecond {
		t.Fatalf("Parallel Dial took too long (%v), expected fast winner selection", elapsed)
	}

	<-accepted

	// Kiểm tra timeout khi toàn bộ địa chỉ đều chết
	timeoutStart := time.Now()
	_, err = Dial(ctx, []string{deadAddr, "127.0.0.1:1"}, fp, 400*time.Millisecond)
	if err == nil {
		t.Fatal("expected Dial to dead addresses to fail with timeout")
	}
	if time.Since(timeoutStart) > 2*time.Second {
		t.Fatalf("Dial did not respect timeout bound")
	}
}

func TestT1_4_NoGoroutineLeak(t *testing.T) {
	// Đợi các goroutine nền ổn định trước khi đo
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	for i := 0; i < 5; i++ {
		ln, fp, err := Listen("127.0.0.1:0")
		if err != nil {
			t.Fatalf("iter %d Listen failed: %v", i, err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s, err := ln.Accept(ctx)
			if err == nil {
				_ = s.Close()
			}
		}()

		sess, err := Dial(ctx, []string{ln.Addr().String()}, fp, 2*time.Second)
		if err != nil {
			cancel()
			_ = ln.Close()
			t.Fatalf("iter %d Dial failed: %v", i, err)
		}
		_ = sess.Close()
		<-done
		cancel()
		_ = ln.Close()
	}

	// Cho phép quic-go dọn dẹp socket nền
	time.Sleep(300 * time.Millisecond)
	runtime.GC()
	afterGoroutines := runtime.NumGoroutine()

	// Chênh lệch không vượt quá 2 goroutine nền của runtime
	if afterGoroutines > baseGoroutines+2 {
		t.Fatalf("goroutine leak detected: before=%d, after=%d", baseGoroutines, afterGoroutines)
	}
}