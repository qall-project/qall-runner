package blockstore

import (
	"context"
)

// BlockRegistry fetches raw content-addressed blocks from the remote block-registry-service.
// Matches build-worker's BlockRegistry contract so the same gRPC/HTTP client can be reused.
type BlockRegistry interface {
	GetBlock(ctx context.Context, hash string) ([]byte, error)
}

// BlockWorkspace stages remote block trees into a local cache and materializes isolated
// read-only /registry directories for individual task or worker runs.
type BlockWorkspace interface {
	Stage(ctx context.Context, rootHashes []string, onFetch func(rootHash string)) error
	Materialize(ctx context.Context, runID string, rootHashes []string, onFetch func(rootHash string)) (string, error)
	ReleaseRun(runID string) error
	EvictRoots(rootHashes []string) error
}
