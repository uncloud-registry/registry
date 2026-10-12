package chunkstore

import (
	"context"
	"fmt"
	"io"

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

// readCloser adds Close to file.Joiner, which has Read, Seek, ReadAt and Size.
type readCloser struct {
	file.Joiner
}

func (readCloser) Close() error { return nil }

// Join returns a streaming reader over the file rooted at root and its span.
// replicaLevel is the dispersed-replica level of the root chunk (NONE unless the
// root was written with replicas); the erasure-coding level is decoded from the
// root chunk itself. Reads use Bee's default getter configuration from ctx.
func Join(ctx context.Context, g storage.Getter, root swarm.Address, replicaLevel redundancy.Level) (io.ReadCloser, int64, error) {
	j, size, err := joiner.New(ctx, g, NoopPutter{}, root, replicaLevel)
	if err != nil {
		return nil, 0, err
	}
	return readCloser{Joiner: j}, size, nil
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
