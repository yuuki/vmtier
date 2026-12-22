package indexdisk

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestAllocationUnit(t *testing.T) {
	fs := unix.Statfs_t{Bsize: 65536, Frsize: 4096}
	if got := allocationUnit(fs); got != 4096 {
		t.Fatal(got)
	}
	fs.Frsize = 0
	if got := allocationUnit(fs); got != 65536 {
		t.Fatal(got)
	}
}
