// Package indexdisk stores disposable raw Cold indexes. Its blocking methods
// are for disk workers. Callers supply the expected identity from a live plan.
package indexdisk

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	maxIndex = 16 << 20
	marker   = ".vmtier-index-v1"
)

var (
	ErrCorrupt = errors.New("disk index differs from catalog")
	errUnsafe  = errors.New("unsafe or unrecognized index cache directory")
)

// Scope belongs to one selected window. Locator fields must be normalized.
type Scope struct {
	StoreType, Path, Endpoint, Region, Bucket, Prefix string
	CatalogID, Tenant, SourceID                       string
	Generation, Format                                uint64
}

type Key struct {
	name string
	size int64
	sum  [sha256.Size]byte
}

func (s Scope) Key(object string, size int64, digest string) (Key, error) {
	var k Key
	if size <= 0 || size > maxIndex || len(digest) != hex.EncodedLen(len(k.sum)) || object == "" ||
		s.CatalogID == "" || s.Tenant == "" || s.SourceID == "" || s.Generation == 0 || s.Format == 0 || s.StoreType == "" {
		return k, errors.New("invalid index descriptor")
	}
	if _, err := hex.Decode(k.sum[:], []byte(digest)); err != nil {
		return Key{}, err
	}
	h := sha256.New()
	number := func(n uint64) {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], n)
		h.Write(buf[:])
	}
	for _, v := range []string{marker, s.StoreType, s.Path, s.Endpoint, s.Region, s.Bucket, s.Prefix, s.CatalogID, s.Tenant, s.SourceID, object} {
		number(uint64(len(v)))
		h.Write([]byte(v))
	}
	number(s.Generation)
	number(s.Format)
	number(uint64(size))
	h.Write(k.sum[:])
	k.name = "idx-" + hex.EncodeToString(h.Sum(nil))
	k.size = size
	return k, nil
}

func (k Key) String() string { return k.name }
func (k Key) valid(data []byte) bool {
	return k.size > 0 && int64(len(data)) == k.size && sha256.Sum256(data) == k.sum
}

func indexName(name string) bool {
	if len(name) != 68 || !strings.HasPrefix(name, "idx-") {
		return false
	}
	for _, c := range name[4:] {
		if !(c >= 'a' && c <= 'f' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

// Walk from / so a symlink in any component cannot retarget the lock.
func lockDirectory(path string) (*os.File, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return nil, errUnsafe
	}
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open("/", flags, 0)
	if err != nil {
		return nil, err
	}
	for _, part := range strings.Split(path[1:], "/") {
		next, e := unix.Openat(fd, part, flags, 0)
		_ = unix.Close(fd)
		if e != nil {
			return nil, e
		}
		fd = next
	}
	dir := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err == nil && (st.Uid != uint32(os.Geteuid()) || st.Mode&07777 != 0700) {
		err = errUnsafe
	}
	if err == nil {
		err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
	}
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	return dir, nil
}

func (s *Store) fd() int { return int(s.dir.Fd()) }

// All names are one component, generated here or recognized by indexName.
func (s *Store) create(name string) (*os.File, error) {
	fd, err := unix.Openat(s.fd(), name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func privateFile(st *unix.Stat_t) bool {
	return st.Mode&(unix.S_IFMT|07777) == unix.S_IFREG|0600 && st.Nlink == 1 && st.Uid == uint32(os.Geteuid())
}

func (s *Store) read(k Key) ([]byte, error) {
	fd, err := unix.Openat(s.fd(), k.name, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), k.name)
	defer f.Close()
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if !privateFile(&st) {
		return nil, errUnsafe
	}
	if st.Size != k.size {
		return nil, ErrCorrupt
	}
	b := make([]byte, k.size)
	if _, err = io.ReadFull(f, b); err != nil {
		return nil, err
	}
	if !k.valid(b) {
		return nil, ErrCorrupt
	}
	return b, nil
}

// A pending digest has a single writer. O_EXCL also refuses stale temporaries.
// The bool reports a cleanup failure that must retain its reservation.
func (s *Store) publish(k Key, b []byte) (bool, error) {
	tmp := k.name + ".tmp"
	f, err := s.create(tmp)
	if err != nil {
		return false, err
	}
	// Creation modes are filtered by umask. Set the exact recovery mode
	// on the exclusive descriptor before any payload can be published.
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(b)
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = unix.Renameat(s.fd(), tmp, s.fd(), k.name)
	}
	if err != nil {
		cleanup := unix.Unlinkat(s.fd(), tmp, 0)
		return cleanup != nil, errors.Join(err, cleanup)
	}
	return false, nil
}
