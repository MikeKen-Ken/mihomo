package webrtcobfs

import (
	"net"
	"testing"
	"time"
)

func TestOneByteRTPRangePacketDoesNotPanic(t *testing.T) {
	secret := DeriveSTUNSecret("short-rtp-packet-repro")

	srvRaw, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen server: %v", err)
	}
	defer srvRaw.Close()

	cliRaw, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen client: %v", err)
	}
	defer cliRaw.Close()

	maliciousRaw, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen attacker: %v", err)
	}
	defer maliciousRaw.Close()

	srv := WrapServerPacketConnWithConfig(srvRaw, ServerConfig{
		Strict:      true,
		STUNSecrets: []string{secret},
	})
	defer srv.Close()

	cli := WrapClientPacketConnWithConfig(cliRaw, ClientConfig{
		STUNSecret: secret,
	})
	defer cli.Close()

	type readResult struct {
		payload string
		addr    net.Addr
		err     error
	}

	srvRead := make(chan readResult, 4)
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := srv.ReadFrom(buf)
			if rerr != nil {
				srvRead <- readResult{err: rerr}
				return
			}
			srvRead <- readResult{payload: string(buf[:n]), addr: addr}
		}
	}()

	cliRead := make(chan readResult, 4)
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := cli.ReadFrom(buf)
			if rerr != nil {
				cliRead <- readResult{err: rerr}
				return
			}
			cliRead <- readResult{payload: string(buf[:n]), addr: addr}
		}
	}()

	// Complete STUN + DTLS-SRTP handshake and verify initial traffic.
	if _, err := cli.WriteTo([]byte("handshake"), srvRaw.LocalAddr()); err != nil {
		t.Fatalf("initial client WriteTo: %v", err)
	}

	var clientAddr net.Addr
	select {
	case res := <-srvRead:
		if res.err != nil {
			t.Fatalf("server initial ReadFrom: %v", res.err)
		}
		if res.payload != "handshake" {
			t.Fatalf("unexpected initial payload: %q", res.payload)
		}
		clientAddr = res.addr
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial server ReadFrom")
	}

	// Send 1-byte RTP-range packets (0x80 and 0xBF) from the established peer addr to server,
	// and from raw socket to client, to ensure neither ServerPacketConn nor ClientPacketConn panics.
	for _, b := range [][]byte{{0x80}, {0xBF}} {
		if _, err := cliRaw.WriteTo(b, srvRaw.LocalAddr()); err != nil {
			t.Fatalf("raw send %x to server: %v", b[0], err)
		}
		if _, err := maliciousRaw.WriteTo(b, cliRaw.LocalAddr()); err != nil {
			t.Fatalf("raw send %x to client: %v", b[0], err)
		}
	}

	// Follow with valid encrypted packets in both directions.
	if _, err := cli.WriteTo([]byte("after-1byte-c2s"), srvRaw.LocalAddr()); err != nil {
		t.Fatalf("post-malformed client WriteTo: %v", err)
	}
	select {
	case res := <-srvRead:
		if res.err != nil {
			t.Fatalf("server ReadFrom after 1-byte packet: %v", res.err)
		}
		if res.payload != "after-1byte-c2s" {
			t.Fatalf("unexpected server payload: %q", res.payload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for post-malformed server ReadFrom")
	}

	if _, err := srv.WriteTo([]byte("after-1byte-s2c"), clientAddr); err != nil {
		t.Fatalf("post-malformed server WriteTo: %v", err)
	}
	select {
	case res := <-cliRead:
		if res.err != nil {
			t.Fatalf("client ReadFrom after 1-byte packet: %v", res.err)
		}
		if res.payload != "after-1byte-s2c" {
			t.Fatalf("unexpected client payload: %q", res.payload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for post-malformed client ReadFrom")
	}
}
