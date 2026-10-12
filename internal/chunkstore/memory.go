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

func NewMemory() *Memory { return &Memory{m: map[string]swarm.Chunk{}} }

func (s *Memory) Put(_ context.Context, ch swarm.Chunk) error {
	if ch.Stamp() == nil {
		return ErrNoStamp
	}
	s.mu.Lock()
	s.m[ch.Address().ByteString()] = ch
	s.mu.Unlock()
	return nil
}

func (s *Memory) Get(_ context.Context, a swarm.Address) (swarm.Chunk, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if ch, ok := s.m[a.ByteString()]; ok {
		return ch, nil
	}
	return nil, storage.ErrNotFound
}

func (s *Memory) Len() int { s.mu.RLock(); defer s.mu.RUnlock(); return len(s.m) }
