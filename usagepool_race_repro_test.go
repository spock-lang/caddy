package caddy

import (
	"errors"
	"sync/atomic"
	"testing"
)

type testDestructible struct {
	destructed atomic.Int32
}

func (d *testDestructible) Destruct() error {
	d.destructed.Add(1)
	return nil
}

func TestUsagePoolLoadOrStoreNotEvictedByFailedLoadOrNew(t *testing.T) {
	pool := NewUsagePool()

	inConstruct := make(chan struct{})
	release := make(chan struct{})
	errBoom := errors.New("construct failed")

	newDone := make(chan error, 1)
	go func() {
		_, _, err := pool.LoadOrNew("k", func() (Destructor, error) {
			close(inConstruct)
			<-release
			return nil, errBoom
		})
		newDone <- err
	}()

	<-inConstruct

	storedVal := &testDestructible{}
	storeDone := make(chan struct {
		val    any
		loaded bool
	}, 1)
	go func() {
		v, loaded := pool.LoadOrStore("k", storedVal)
		storeDone <- struct {
			val    any
			loaded bool
		}{v, loaded}
	}()

	// Deterministically wait until LoadOrStore has observed the in-flight entry and bumped refs to 2.
	for {
		if refs, ok := pool.References("k"); ok && refs == 2 {
			break
		}
	}

	close(release)

	if err := <-newDone; !errors.Is(err, errBoom) {
		t.Fatalf("LoadOrNew err = %v, want %v", err, errBoom)
	}
	res := <-storeDone
	if res.val != storedVal {
		t.Fatalf("LoadOrStore returned %v, want storedVal", res.val)
	}
	if res.loaded {
		t.Fatalf("LoadOrStore returned loaded=true even though it stored a new value after failed LoadOrNew")
	}

	// The live value stored by LoadOrStore must still be in the pool with exactly 1 reference.
	refs, ok := pool.References("k")
	if !ok || refs != 1 {
		t.Fatalf("pool.References(\"k\") = (%d, %v), want (1, true)", refs, ok)
	}

	// Deleting once must remove it and invoke Destruct exactly once.
	deleted, err := pool.Delete("k")
	if err != nil {
		t.Fatalf("Delete error: %v", err)
	}
	if !deleted {
		t.Fatalf("Delete(\"k\") deleted=false, want true")
	}
	if got := storedVal.destructed.Load(); got != 1 {
		t.Fatalf("Destruct called %d times, want 1", got)
	}
}
