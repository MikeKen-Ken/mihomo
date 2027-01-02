package httputils

import (
	"bytes"
	"io"
	"sync"
	"testing"
	"time"
)

func TestUploadPipeSynchronousDelivery(t *testing.T) {
	pr, pw := NewUploadPipe()
	defer pr.Close()
	defer pw.Close()

	// Step 1: Write blocks until reader performs BOTH the data read AND the trailing zero-byte read.
	writeDone := make(chan error, 1)
	go func() {
		_, err := pw.Write([]byte("hello"))
		writeDone <- err
	}()

	buf := make([]byte, 16)
	n, err := pr.Read(buf)
	if err != nil {
		t.Fatalf("first read failed: %v", err)
	}
	if string(buf[:n]) != "hello" {
		t.Fatalf("got %q, want %q", string(buf[:n]), "hello")
	}

	// Write should still wait for the second (next-chunk) Read on pr.
	select {
	case err := <-writeDone:
		t.Fatalf("Write returned before next body read (err=%v)", err)
	case <-time.After(20 * time.Millisecond):
	}

	// Simulate transport issuing its next Read (or peeking) before Write finishes.
	nextReadDone := make(chan error, 1)
	go func() {
		n2, err2 := pr.Read(buf)
		if err2 != nil {
			nextReadDone <- err2
			return
		}
		if n2 != 0 {
			t.Errorf("expected 0-byte read from trailing Write(nil), got %d", n2)
		}
		nextReadDone <- nil
	}()

	if err := <-writeDone; err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
	if err := <-nextReadDone; err != nil {
		t.Fatalf("second Read returned error: %v", err)
	}
}

func TestUploadPipeZeroByteWrite(t *testing.T) {
	pr, pw := NewUploadPipe()
	defer pr.Close()
	defer pw.Close()

	readCh := make(chan int, 1)
	go func() {
		buf := make([]byte, 8)
		n, _ := pr.Read(buf)
		readCh <- n
	}()

	n, err := pw.Write(nil)
	if err != nil {
		t.Fatalf("zero-byte write failed: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected 0 written, got %d", n)
	}
	if got := <-readCh; got != 0 {
		t.Fatalf("expected 0 read, got %d", got)
	}
}

func TestUploadPipeConcurrentWriters(t *testing.T) {
	pr, pw := NewUploadPipe()

	const writers = 4
	const writesPerWriter = 10
	payload := []byte("chunk-")

	var readWG sync.WaitGroup
	readWG.Add(1)
	var received bytes.Buffer
	go func() {
		defer readWG.Done()
		buf := make([]byte, 64)
		for {
			n, err := pr.Read(buf)
			if n > 0 {
				received.Write(buf[:n])
			}
			if err == io.EOF {
				return
			}
			if err != nil {
				t.Errorf("unexpected read error: %v", err)
				return
			}
		}
	}()

	var writeWG sync.WaitGroup
	for i := 0; i < writers; i++ {
		writeWG.Add(1)
		go func() {
			defer writeWG.Done()
			for j := 0; j < writesPerWriter; j++ {
				if _, err := pw.Write(payload); err != nil {
					t.Errorf("concurrent write failed: %v", err)
					return
				}
			}
		}()
	}
	writeWG.Wait()
	if err := pw.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	readWG.Wait()

	wantLen := writers * writesPerWriter * len(payload)
	if received.Len() != wantLen {
		t.Fatalf("got %d bytes, want %d", received.Len(), wantLen)
	}
}
