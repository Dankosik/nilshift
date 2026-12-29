package regfile

import (
	"errors"
	"io"
	"math"
	"os"
)

var (
	ErrNotRegular = errors.New("file must be a regular file")
	ErrTooLarge   = errors.New("file exceeds maximum size")
	ErrRead       = errors.New("file cannot be read")
)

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
