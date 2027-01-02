// Package regfile provides a Layer 1 bounded regular-file reader for
// operator-configured files (configs, secrets, and TLS bundles).
//
// Reads reject non-regular files (such as FIFOs, devices, or directories) both
// before and after open, enforce a strict byte ceiling, detect concurrent size
// changes during reading, and return redacted sentinel errors without leaking
// OS paths or syscall messages.
package regfile

import (
	"errors"
	"io"
	"math"
	"os"
)

var (
	// ErrNotRegular reports that the target path is not a regular file.
	ErrNotRegular = errors.New("file must be a regular file")
	// ErrTooLarge reports that the file exceeds the caller's maxBytes limit.
	ErrTooLarge = errors.New("file exceeds maximum size")
	// ErrRead reports an invalid argument, missing or unreadable file, or a
	// file whose size changed while being read.
	ErrRead = errors.New("file cannot be read")
)

// Read opens path as a regular file and returns its contents if its size is at
// most maxBytes. Returns ErrRead for an empty path, non-positive maxBytes,
// unreadable file, or size mismatch during reading; ErrNotRegular for
// non-regular files; and ErrTooLarge when size exceeds maxBytes.
func Read(path string, maxBytes int64) ([]byte, error) {
	if path == "" || maxBytes <= 0 {
		return nil, ErrRead
	}
	pathInfo, err := os.Stat(path)
	if err != nil {
		return nil, ErrRead
	}
	if !pathInfo.Mode().IsRegular() {
		return nil, ErrNotRegular
	}

	f, err := os.Open(path) //nolint:gosec // G304: operator-configured regular file path
	if err != nil {
		return nil, ErrRead
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, ErrRead
	}
	if !info.Mode().IsRegular() {
		return nil, ErrNotRegular
	}
	size := info.Size()
	if size > maxBytes {
		return nil, ErrTooLarge
	}
	if size < 0 || size == math.MaxInt64 {
		return nil, ErrRead
	}

	data, err := io.ReadAll(io.LimitReader(f, size+1))
	if err != nil {
		return nil, ErrRead
	}
	readSize := int64(len(data))
	if readSize > maxBytes {
		return nil, ErrTooLarge
	}
	if readSize != size {
		return nil, ErrRead
	}
	return data, nil
}
