//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package sstable

import (
	"os"
	"syscall"
)

type mappedFile struct {
	data []byte
}

func mapFile(f *os.File, size int64) (*mappedFile, error) {
	data, err := syscall.Mmap(int(f.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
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
	if m == nil || m.data == nil {
		return nil
	}
	err := syscall.Munmap(m.data)
	m.data = nil
	return err
}
