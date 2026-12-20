package process

import (
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestFindProcessNameWindowsLiveAndConcurrent(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, aerr := ln.Accept()
		if aerr == nil {
			defer conn.Close()
			buf := make([]byte, 1)
			_, _ = conn.Read(buf)
		}
	}()

	cli, err := net.Dial("tcp4", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	addrPort := cli.LocalAddr().(*net.TCPAddr).AddrPort()
	exeBase := strings.ToLower(filepath.Base(os.Args[0]))

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, pp, ferr := findProcessName(TCP, addrPort.Addr(), int(addrPort.Port()))
				if ferr != nil {
					t.Errorf("findProcessName hit err: %v", ferr)
					return
				}
				if got := strings.ToLower(filepath.Base(pp)); got != exeBase {
					t.Errorf("got %q want %q", got, exeBase)
					return
				}
			}
		}()
	}
	wg.Wait()

	// Miss check (unused port)
	if _, _, merr := findProcessName(TCP, netip.MustParseAddr("127.0.0.1"), 65531); merr == nil {
		t.Log("unexpectedly found process on port 65531")
	}
}

func BenchmarkFindProcessNameWindowsTCP(b *testing.B) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, aerr := ln.Accept()
		if aerr == nil {
			defer conn.Close()
			buf := make([]byte, 1)
			_, _ = conn.Read(buf)
		}
	}()
	cli, err := net.Dial("tcp4", ln.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	defer cli.Close()
	addrPort := cli.LocalAddr().(*net.TCPAddr).AddrPort()

	b.Run("HitSnapshot", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := findProcessName(TCP, addrPort.Addr(), int(addrPort.Port())); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("MissTableHint", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _, _ = findProcessName(TCP, netip.MustParseAddr("127.0.0.1"), 65531)
		}
	})
}
