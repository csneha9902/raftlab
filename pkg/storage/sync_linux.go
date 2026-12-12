//go:build linux

package storage

import "os"

// syncFile flushes file data and metadata to durable storage via fsync(2) on Linux.
func syncFile(f *os.File) error {
	return f.Sync()
}

// syncDir flushes directory metadata updates (such as atomic renames) on Linux.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}
