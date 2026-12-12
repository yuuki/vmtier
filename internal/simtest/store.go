package simtest

import (
	"context"

	"github.com/yuuki/vmtier/internal/objectstore"
)

// Backend is the object store behind a Store.
type Backend interface {
	objectstore.BlobStore
	objectstore.Deleter
}

// Store is a task's view of the object store. It has no multipart upload and
// no size-bounded read, so the code under test uses Put and Get.
type Store struct {
	sim  *Sim
	task string
	real Backend
}

var (
	_ objectstore.BlobStore = (*Store)(nil)
	_ objectstore.Deleter   = (*Store)(nil)
)

// Store returns the view of real for the task.
func (s *Sim) Store(task string, real Backend) *Store {
	return &Store{sim: s, task: task, real: real}
}

func (b *Store) Get(ctx context.Context, key string) ([]byte, error) {
	return call(b.sim, ctx, b.task, &Op{Name: "Get", Keys: []string{key}}, func() ([]byte, error) { return b.real.Get(ctx, key) })
}

func (b *Store) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return call(b.sim, ctx, b.task, &Op{Name: "GetRange", Keys: []string{key}}, func() ([]byte, error) { return b.real.GetRange(ctx, key, offset, length) })
}

// damaged returns the bytes that a Torn or Partial PUT stores: the first half
// of data, or, when the test asked for it with Sim.FlipDamage, data of the
// same length with one byte changed. A check of the length alone must not
// take the second for the object.
func (b *Store) damaged(data []byte) []byte { return b.sim.damaged(data) }

func (s *Sim) damaged(data []byte) []byte {
	if !s.FlipDamage || len(data) == 0 {
		return data[:len(data)/2]
	}
	out := append([]byte(nil), data...)
	out[len(out)/2] ^= 0xff
	return out
}

// Put stores data. The outcomes Torn and Partial store damaged bytes
// instead, as a provider that acknowledges or fails a bad upload.
func (b *Store) Put(ctx context.Context, key string, data []byte) error {
	op := &Op{Name: "Put", Keys: []string{key}, Arg: append([]byte(nil), data...)}
	outcome, err := b.sim.enter(ctx, b.task, op)
	if err != nil {
		return err
	}
	switch outcome {
	case OK:
		err = b.real.Put(ctx, key, data)
	case Lost:
		if err = b.real.Put(ctx, key, data); err == nil {
			err = ErrLostReply
		}
	case Fail:
		err = ErrInjected
	case Torn:
		err = b.real.Put(ctx, key, b.damaged(data))
	case Partial:
		if err = b.real.Put(ctx, key, b.damaged(data)); err == nil {
			err = ErrInjected
		}
	default:
		panic("simtest: unknown outcome " + string(outcome))
	}
	b.sim.exit(op, err)
	return err
}

func (b *Store) Delete(ctx context.Context, key string) error {
	return do(b.sim, ctx, b.task, &Op{Name: "Delete", Keys: []string{key}}, func() error { return b.real.Delete(ctx, key) })
}
