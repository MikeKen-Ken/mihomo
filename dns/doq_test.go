package dns

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/tls"
	D "github.com/miekg/dns"
)

func newTestQUICPair(t *testing.T) (clientConn *quic.Conn, serverConn *quic.Conn) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}

	serverPC, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen server udp: %v", err)
	}
	serverTr := &quic.Transport{Conn: serverPC}
	ln, err := serverTr.Listen(&tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{NextProtoDQ},
	}, &quic.Config{})
	if err != nil {
		_ = serverPC.Close()
		t.Fatalf("quic listen: %v", err)
	}

	clientPC, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		_ = ln.Close()
		_ = serverPC.Close()
		t.Fatalf("listen client udp: %v", err)
	}
	clientTr := &quic.Transport{Conn: clientPC}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	acceptCh := make(chan *quic.Conn, 1)
	acceptErrCh := make(chan error, 1)
	go func() {
		c, aerr := ln.Accept(ctx)
		if aerr != nil {
			acceptErrCh <- aerr
			return
		}
		acceptCh <- c
	}()

	cConn, err := clientTr.Dial(ctx, serverPC.LocalAddr(), &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{NextProtoDQ},
	}, &quic.Config{})
	if err != nil {
		_ = clientPC.Close()
		_ = ln.Close()
		_ = serverPC.Close()
		t.Fatalf("quic dial: %v", err)
	}

	var sConn *quic.Conn
	select {
	case sConn = <-acceptCh:
	case aerr := <-acceptErrCh:
		_ = cConn.CloseWithError(0, "")
		_ = clientPC.Close()
		_ = ln.Close()
		_ = serverPC.Close()
		t.Fatalf("quic accept: %v", aerr)
	}

	t.Cleanup(func() {
		_ = cConn.CloseWithError(0, "")
		_ = sConn.CloseWithError(0, "")
		_ = ln.Close()
		_ = clientTr.Close()
		_ = serverTr.Close()
		_ = clientPC.Close()
		_ = serverPC.Close()
	})

	return cConn, sConn
}

func TestDoQCanceledQueryDoesNotCloseSharedConnection(t *testing.T) {
	clientConn, serverConn := newTestQUICPair(t)

	recreated := false
	doq := &dnsOverQUIC{
		addr:       serverConn.LocalAddr().String(),
		conn:       clientConn,
		quicConfig: &quic.Config{KeepAlivePeriod: QUICKeepAlivePeriod},
		openConnFn: func(ctx context.Context) (*quic.Conn, error) {
			recreated = true
			return nil, errors.New("unexpected reconnect")
		},
	}
	defer func() {
		doq.connMu.Lock()
		doq.conn = nil
		doq.connMu.Unlock()
		_ = doq.Close()
	}()

	// 1) openStream with a canceled context must return without calling getConnection(ctx, false)
	// or closing the shared connection.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := doq.openStream(canceledCtx, clientConn); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from openStream, got %v", err)
	}
	if recreated {
		t.Fatal("openStream triggered connection recreation on canceled context")
	}
	if clientConn.Context().Err() != nil {
		t.Fatalf("shared clientConn was closed after canceled openStream: %v", clientConn.Context().Err())
	}

	// 2) ExchangeContext canceled while waiting on server response must cancel the stream
	// with QUICCodeRequestCancelled (3) and keep the shared *quic.Conn alive.
	streamOpened := make(chan struct{})
	serverErrCh := make(chan error, 1)
	go func() {
		s, err := serverConn.AcceptStream(context.Background())
		if err != nil {
			serverErrCh <- err
			return
		}
		close(streamOpened)
		buf := make([]byte, 512)
		_, _ = s.Read(buf)
		// Wait until client cancels the read side; Read returns StreamError with ErrorCode 3.
		_, err = s.Read(buf)
		serverErrCh <- err
	}()

	queryCtx, queryCancel := context.WithCancel(context.Background())
	msg := new(D.Msg)
	msg.SetQuestion("example.com.", D.TypeA)

	exchErrCh := make(chan error, 1)
	go func() {
		_, err := doq.ExchangeContext(queryCtx, msg)
		exchErrCh <- err
	}()

	<-streamOpened
	queryCancel()

	exchErr := <-exchErrCh
	if exchErr == nil {
		t.Fatal("expected error from canceled ExchangeContext, got nil")
	}

	doq.connMu.RLock()
	stillSameConn := doq.conn == clientConn
	doq.connMu.RUnlock()
	if !stillSameConn || recreated {
		t.Fatalf("shared doq.conn was replaced or closed on canceled query (stillSameConn=%v, recreated=%v)", stillSameConn, recreated)
	}
	if clientConn.Context().Err() != nil {
		t.Fatalf("shared clientConn closed after canceled ExchangeContext: %v", clientConn.Context().Err())
	}

	select {
	case <-serverErrCh:
	case <-time.After(2 * time.Second):
	}
}
