//go:build !aix && !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !solaris && !windows

package sstable

import (
	"io"
	"os"
	"syscall"
)

type mappedFile struct {
	data []byte
}

func mapFile(f *os.File, size int64) (*mappedFile, error) {
	data := make([]byte, size)
	if _, err := f.ReadAt(data, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return &mappedFile{data: data}, nil
}

func (m *mappedFile) read(offset int64, size uint32) ([]byte, error) {
	if offset < 0 || offset+int64(size) < offset || offset+int64(size) > int64(len(m.data)) {
		return nil, syscall.EINVAL
	}
	buf := make([]byte, size)
	copy(buf, m.data[offset:offset+int64(size)])
	return buf, nil
}

func (m *mappedFile) ReadByteAt(offset uint64) (byte, bool) {
	if offset >= uint64(len(m.data)) {
		return 0, false
	}
	return m.data[offset], true
}

func (m *mappedFile) close() error {
	m.data = nil
	return nil
}
