package quictransport

import (
	"bytes"
	"context"
	"crypto/rand"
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