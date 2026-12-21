package indexdisk

import "golang.org/x/sys/unix"

// Linux reports the accounting unit separately from the optimal transfer
// size. Both fields vary in width and signedness across architectures.
func allocationUnit(fs unix.Statfs_t) int64 {
	if fs.Frsize > 0 {
		return blockBytes(fs.Frsize)
	}
	return blockBytes(fs.Bsize)
}

func blockBytes[T int32 | int64 | uint32](size T) int64 { return int64(size) }
