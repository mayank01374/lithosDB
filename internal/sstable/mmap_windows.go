//go:build windows

package sstable

import (
	"os"
	"syscall"
	"unsafe"
)

const pageReadOnly = 0x02
const fileMapRead = 0x0004

var (
	kernel32              = syscall.NewLazyDLL("kernel32.dll")
	readProcessMemoryProc = kernel32.NewProc("ReadProcessMemory")
)

type mappedFile struct {
	addr    uintptr
	mapping syscall.Handle
	size    int64
}

func mapFile(f *os.File, size int64) (*mappedFile, error) {
	mapping, err := syscall.CreateFileMapping(
		syscall.Handle(f.Fd()),
		nil,
		pageReadOnly,
		uint32(uint64(size)>>32),
		uint32(uint64(size)&0xffffffff),
		nil,
	)
	if err != nil {
		return nil, err
	}
	addr, err := syscall.MapViewOfFile(mapping, fileMapRead, 0, 0, uintptr(size))
	if err != nil {
		syscall.CloseHandle(mapping)
		return nil, err
	}
	return &mappedFile{
		addr:    addr,
		mapping: mapping,
		size:    size,
	}, nil
}

func (m *mappedFile) read(offset int64, size uint32) ([]byte, error) {
	if offset < 0 || offset+int64(size) < offset || offset+int64(size) > m.size {
		return nil, syscall.EINVAL
	}
	buf := make([]byte, size)
	if size == 0 {
		return buf, nil
	}
	process, err := syscall.GetCurrentProcess()
	if err != nil {
		return nil, err
	}
	var read uintptr
	ok, _, callErr := readProcessMemoryProc.Call(
		uintptr(process),
		m.addr+uintptr(offset),
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(size),
		uintptr(unsafe.Pointer(&read)),
	)
	if ok == 0 {
		return nil, callErr
	}
	if read != uintptr(size) {
		return nil, syscall.EIO
	}
	return buf, nil
}

func (m *mappedFile) ReadByteAt(offset uint64) (byte, bool) {
	if offset >= uint64(m.size) {
		return 0, false
	}
	var value byte
	process, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, false
	}
	var read uintptr
	ok, _, _ := readProcessMemoryProc.Call(
		uintptr(process),
		m.addr+uintptr(offset),
		uintptr(unsafe.Pointer(&value)),
		1,
		uintptr(unsafe.Pointer(&read)),
	)
	return value, ok != 0 && read == 1
}

func (m *mappedFile) close() error {
	if m == nil {
		return nil
	}
	var first error
	if m.addr != 0 {
		if err := syscall.UnmapViewOfFile(m.addr); err != nil {
			first = err
		}
		m.addr = 0
	}
	if m.mapping != 0 {
		if err := syscall.CloseHandle(m.mapping); err != nil && first == nil {
			first = err
		}
		m.mapping = 0
	}
	return first
}
