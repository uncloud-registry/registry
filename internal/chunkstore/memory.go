package chunkstore

import (
	"context"
	"sync"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

type Memory struct {
	mu sync.RWMutex
	m  map[string]swarm.Chunk
}

var _ Store = (*Memory)(nil)

func NewMemory() *Memory { return &Memory{m: map[string]swarm.Chunk{}} }

// clone copies Data, address, and metadata so stored state is isolated from callers.
func clone(ch swarm.Chunk) swarm.Chunk {
	c := swarm.NewChunk(ch.Address().Clone(), append([]byte(nil), ch.Data()...)).
		WithTagID(ch.TagID()).
		WithBatch(ch.Depth(), ch.BucketDepth(), ch.Immutable())
	if st := ch.Stamp(); st != nil {
		c = c.WithStamp(st.Clone())
	}
	return c
}

func (s *Memory) Put(_ context.Context, ch swarm.Chunk) error {
	if ch.Stamp() == nil {
		return ErrNoStamp
	}
	c := clone(ch)
	s.mu.Lock()
	s.m[ch.Address().ByteString()] = c
	s.mu.Unlock()
	return nil
}

func (s *Memory) Get(_ context.Context, a swarm.Address) (swarm.Chunk, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if ch, ok := s.m[a.ByteString()]; ok {
		return clone(ch), nil
	}
	return nil, storage.ErrNotFound
}

func (s *Memory) Len() int { s.mu.RLock(); defer s.mu.RUnlock(); return len(s.m) }
