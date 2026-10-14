package docstore

import (
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// Compile-time assertions that Files satisfies every seam it will be wired
// into. This lives in a _test file so docstore's production code does not
// import registry or publish (and creates no import cycle).
var (
	_ registry.ObjectUploader        = (*Files)(nil)
	_ registry.ObjectStore           = (*Files)(nil)
	_ registry.BoundedBytesReader    = (*Files)(nil)
	_ registry.BoundedObjectStreamer = (*Files)(nil)
	_ resolve.Reader                 = (*Files)(nil)
	_ publish.ObjectUploader         = (*Files)(nil)

	// The production batch putter satisfies the docstore seam.
	_ BatchPutter = (*chunkstore.WindowedPutter)(nil)
)
