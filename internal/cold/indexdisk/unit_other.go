//go:build !linux

package indexdisk

import "golang.org/x/sys/unix"

func allocationUnit(fs unix.Statfs_t) int64 { return int64(fs.Bsize) }
