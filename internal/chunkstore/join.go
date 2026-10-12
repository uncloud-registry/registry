package chunkstore

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"github.com/ethersphere/bee/v2/pkg/file"
	"github.com/ethersphere/bee/v2/pkg/file/joiner"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// NoopPutter satisfies storage.Putter and discards every chunk. The joiner uses
// it only to cache reconstructed chunks, so nothing is written on the read path.
type NoopPutter struct{}

var _ storage.Putter = NoopPutter{}

func (NoopPutter) Put(context.Context, swarm.Chunk) error { return nil }

// scopedGetter bounds every underlying Get by both the per-call context and a
// scope context, so cancelling the scope releases in-flight reads. Bee's
// redundancy prefetch derives its context from context.Background(), ignoring
// the context given to joiner.New, which is why the getter itself is scoped.
type scopedGetter struct {
	g     storage.Getter
	scope context.Context
}

func (s scopedGetter) Get(ctx context.Context, addr swarm.Address) (swarm.Chunk, error) {
	if err := s.scope.Err(); err != nil {
		return nil, err
	}
	mergedCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.scope, cancel)
	defer stop()
	return s.g.Get(mergedCtx, addr)
}

// readCloser adds a real Close to file.Joiner, which has Read, ReadAt, Seek and
// Size. Close cancels the join scope so Bee's background fetches stop; reads
// afterwards fail with os.ErrClosed while Size keeps reporting the span.
type readCloser struct {
	file.Joiner
	cancel context.CancelFunc
	closed atomic.Bool
}

var _ io.ReadCloser = (*readCloser)(nil)

func (r *readCloser) Close() error {
	r.closed.Store(true)
	r.cancel()
	return nil
}

func (r *readCloser) closedErr() error {
	return fmt.Errorf("chunkstore: join reader closed: %w", os.ErrClosed)
}

func (r *readCloser) Read(b []byte) (int, error) {
	if r.closed.Load() {
		return 0, r.closedErr()
	}
	return r.Joiner.Read(b)
}

func (r *readCloser) ReadAt(b []byte, off int64) (int, error) {
	if r.closed.Load() {
		return 0, r.closedErr()
	}
	return r.Joiner.ReadAt(b, off)
}

func (r *readCloser) Seek(offset int64, whence int) (int64, error) {
	if r.closed.Load() {
		return 0, r.closedErr()
	}
	return r.Joiner.Seek(offset, whence)
}

func (r *readCloser) IterateChunkAddresses(fn swarm.AddressIterFunc) error {
	if r.closed.Load() {
		return r.closedErr()
	}
	return r.Joiner.IterateChunkAddresses(fn)
}

// Size keeps working after Close.
func (r *readCloser) Size() int64 { return r.Joiner.Size() }

// Join returns a streaming reader over the file rooted at root and its span.
// replicaLevel is the dispersed-replica level of the root chunk (NONE unless the
// root was written with replicas); the erasure-coding level is decoded from the
// root chunk itself. Reads use Bee's default getter configuration from ctx.
//
// Join does not verify chunk content addresses; g must (Gateways does, Memory
// does not). Close cancels the join scope and releases Bee's background
// prefetches, which do not observe the context given to joiner.New.
func Join(ctx context.Context, g storage.Getter, root swarm.Address, replicaLevel redundancy.Level) (io.ReadCloser, int64, error) {
	jctx, cancel := context.WithCancel(ctx)
	j, size, err := joiner.New(jctx, scopedGetter{g: g, scope: jctx}, NoopPutter{}, root, replicaLevel)
	if err != nil {
		cancel()
		return nil, 0, err
	}
	return &readCloser{Joiner: j, cancel: cancel}, size, nil
}

// Split writes data through Bee's unencrypted pipeline to p and returns the root
// reference. The write path uses p's own stamping/replication decorators.
func Split(ctx context.Context, p storage.Putter, data io.Reader, level redundancy.Level) (swarm.Address, error) {
	if !level.Validate() {
		return swarm.ZeroAddress, fmt.Errorf("invalid redundancy level %d", level)
	}
	pipe := builder.NewPipelineBuilder(ctx, p, false, level)
	return builder.FeedPipeline(ctx, pipe, data)
}
