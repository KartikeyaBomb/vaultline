package client

import (
	"io/fs"
	"syscall"
)

// statExtra returns the inode and ctime (ns) of fi, which came from lstat.
func statExtra(fi fs.FileInfo) (inode uint64, ctimeNs int64) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0
	}
	return st.Ino, st.Ctimespec.Nano()
}
