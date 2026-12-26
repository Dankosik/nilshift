//go:build unix

package service

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestLoadRejectsFIFOWithoutBlocking(t *testing.T) {
	validFile := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(validFile, []byte("Limit: 7\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if valid, err := Load[limitConfig](validFile); err != nil || valid.Limit != 7 {
		t.Fatalf("valid Load = (%+v, %v), want Limit=7", valid, err)
	}

	fifo := filepath.Join(t.TempDir(), "nonregular.yaml")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := Load[limitConfig](fifo)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Load accepted FIFO instead of refusing non-regular file")
		}
	case <-time.After(time.Second):
		t.Fatal("Load blocked on FIFO instead of refusing non-regular file")
	}
}
