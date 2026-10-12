package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

type fakeStamper struct {
	mu    sync.Mutex
	calls int
	addrs []swarm.Address
	stamp swarm.Stamp
	err   error
}

func (f *fakeStamper) Stamp(_ context.Context, addr swarm.Address) (swarm.Stamp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.addrs = append(f.addrs, addr)
	if f.err != nil {
		return nil, f.err
	}
	return f.stamp, nil
}

func fixedStamp() swarm.Stamp {
	return postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
}

// mutatingPutter mutates the chunk it receives in place, mimicking an unsafe downstream.
type mutatingPutter struct{}

func (mutatingPutter) Put(_ context.Context, ch swarm.Chunk) error {
	if len(ch.Data()) > 0 {
		ch.Data()[0] ^= 0xff
	}
	if len(ch.Address().Bytes()) > 0 {
		ch.Address().Bytes()[0] ^= 0xff
	}
	return nil
}

func TestStampingPutterStampsChunk(t *testing.T) {
	mem := NewMemory()
	fs := &fakeStamper{stamp: fixedStamp()}
	p := NewStampingPutter(mem, fs)

	ch, err := cac.New([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	want := ch.Address()
	if err := p.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}

	if fs.calls != 1 {
		t.Fatalf("stamper calls = %d, want 1", fs.calls)
	}
	if len(fs.addrs) != 1 || !fs.addrs[0].Equal(want) {
		t.Fatalf("stamper saw %v, want %s", fs.addrs, want)
	}
	got, err := mem.Get(context.Background(), want)
	if err != nil {
		t.Fatal(err)
	}
	if got.Stamp() == nil {
		t.Fatal("stored chunk has no stamp")
	}
}

func TestStampingPutterDoesNotMutateCaller(t *testing.T) {
	mem := NewMemory()
	fs := &fakeStamper{stamp: fixedStamp()}
	p := NewStampingPutter(mem, fs)

	ch, err := cac.New([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if ch.Stamp() != nil {
		t.Fatal("precondition: chunk already stamped")
	}
	if err := p.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	if ch.Stamp() != nil {
		t.Fatal("caller's chunk was mutated by stamping putter")
	}
}

func TestStampingPutterDownstreamCannotAlias(t *testing.T) {
	fs := &fakeStamper{stamp: fixedStamp()}
	p := NewStampingPutter(mutatingPutter{}, fs)

	ch, err := cac.New([]byte("downstream-alias"))
	if err != nil {
		t.Fatal(err)
	}
	wantData := append([]byte(nil), ch.Data()...)
	wantAddr := append([]byte(nil), ch.Address().Bytes()...)

	if err := p.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ch.Data(), wantData) {
		t.Fatalf("caller data mutated: got %x want %x", ch.Data(), wantData)
	}
	if !bytes.Equal(ch.Address().Bytes(), wantAddr) {
		t.Fatalf("caller address mutated: got %x want %x", ch.Address().Bytes(), wantAddr)
	}
}

func TestStampingPutterConcurrentSameChunk(t *testing.T) {
	mem := NewMemory()
	fs := &fakeStamper{stamp: fixedStamp()}
	p := NewStampingPutter(mem, fs)

	ch, err := cac.New([]byte("concurrent"))
	if err != nil {
		t.Fatal(err)
	}
	const goroutines = 20
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p.Put(context.Background(), ch); err != nil {
				t.Errorf("put: %v", err)
			}
		}()
	}
	wg.Wait()
	if ch.Stamp() != nil {
		t.Fatal("caller's chunk was mutated by stamping putter")
	}
}

func TestStampingPutterStamperError(t *testing.T) {
	mem := NewMemory()
	sentinel := errors.New("boom")
	fs := &fakeStamper{err: sentinel}
	p := NewStampingPutter(mem, fs)

	ch, err := cac.New([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	err = p.Put(context.Background(), ch)
	if !errors.Is(err, sentinel) {
		t.Fatalf("want wrapped sentinel, got %v", err)
	}
	if mem.Len() != 0 {
		t.Fatal("nothing should be stored")
	}
}

func TestStampingPutterNilStamp(t *testing.T) {
	mem := NewMemory()
	fs := &fakeStamper{}
	p := NewStampingPutter(mem, fs)

	ch, err := cac.New([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	err = p.Put(context.Background(), ch)
	if !errors.Is(err, ErrNoStamp) {
		t.Fatalf("want ErrNoStamp, got %v", err)
	}
	if mem.Len() != 0 {
		t.Fatal("nothing should be stored")
	}
}
