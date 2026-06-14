package fsutil

import (
	"errors"
	"os"
	"runtime"
	"syscall"
)

func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	err = d.Sync()
	if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(5)) {
		return nil
	}
	return err
}
