//go:build unix

package chunkstore

import (
	"fmt"
	"os"
	"syscall"
)

// sameFilesystem reports whether paths a and b live on the same filesystem. A
// copy-on-write clone requires it: across filesystems clonefile fails with EXDEV and
// the store falls back to a full physical copy, doubling a current file's disk cost.
func sameFilesystem(a, b string) (bool, error) {
	da, err := deviceID(a)
	if err != nil {
		return false, err
	}
	db, err := deviceID(b)
	if err != nil {
		return false, err
	}
	return da == db, nil
}

func deviceID(path string) (uint64, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, fmt.Errorf("chunkstore: no device id for %q", path)
	}
	return uint64(st.Dev), nil
}
