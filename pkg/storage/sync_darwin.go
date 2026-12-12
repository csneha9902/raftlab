//go:build darwin

package storage

import "os"

// syncFile flushes file data and metadata to physical media on macOS.
// Verified in Go 1.27.5 (internal/poll/fd_fsync_darwin.go): os.File.Sync()
// invokes fcntl(fd, F_FULLFSYNC, 0) with fallback to fsync only on ENOTSUP.
func syncFile(f *os.File) error {
	return f.Sync()
}

// syncDir flushes the directory entry updates (such as atomic renames) to disk.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}
