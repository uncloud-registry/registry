package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

func newStampedChunk(t *testing.T, payload string) swarm.Chunk {
	t.Helper()
	ch, err := cac.New([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	st := postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
	return ch.WithStamp(st)
}

func TestMemoryPutGet(t *testing.T) {
	m := NewMemory()
	ch := newStampedChunk(t, "hello")
	if err := m.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	got, err := m.Get(context.Background(), ch.Address())
	if err != nil || !got.Address().Equal(ch.Address()) {
		t.Fatalf("get: %v %v", got, err)
	}
}

func TestMemoryRejectsNilStamp(t *testing.T) {
	m := NewMemory()
	ch, _ := cac.New([]byte("x"))
	if err := m.Put(context.Background(), ch); !errors.Is(err, ErrNoStamp) {
		t.Fatalf("want ErrNoStamp, got %v", err)
	}
	if m.Len() != 0 {
		t.Fatal("nothing should be stored")
	}
}

func TestMemoryNotFound(t *testing.T) {
	_, err := NewMemory().Get(context.Background(), swarm.ZeroAddress)
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestMemoryDoesNotMutateChunk(t *testing.T) {
	m := NewMemory()
	ch := newStampedChunk(t, "immutable")
	wantAddr := ch.Address()
	wantStamp, err := ch.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	if !ch.Address().Equal(wantAddr) {
		t.Fatal("chunk address was mutated")
	}
	gotStamp, err := ch.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotStamp, wantStamp) {
		t.Fatal("stamp was mutated")
	}
	got, err := m.Get(context.Background(), wantAddr)
	if err != nil {
		t.Fatal(err)
	}
	if got.Stamp() == nil {
		t.Fatal("stored chunk lost its stamp")
	}
}

func TestMemoryConcurrentPutGet(t *testing.T) {
	m := NewMemory()
	const goroutines = 50
	chunks := make([]swarm.Chunk, goroutines)
	for i := range chunks {
		chunks[i] = newStampedChunk(t, fmt.Sprintf("payload-%d", i))
		if err := m.Put(context.Background(), chunks[i]); err != nil {
			t.Fatalf("setup put: %v", err)
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if err := m.Put(context.Background(), chunks[i]); err != nil {
					t.Errorf("put: %v", err)
					return
				}
				if _, err := m.Get(context.Background(), chunks[(i+j)%goroutines].Address()); err != nil {
					t.Errorf("get: %v", err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	if m.Len() != goroutines {
		t.Fatalf("len = %d, want %d", m.Len(), goroutines)
	}
}
