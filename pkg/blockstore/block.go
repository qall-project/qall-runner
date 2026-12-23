package blockstore

import (
	"context"

	dataobj "github.com/qall-project/qall-data/go/pkg/object"
)

// BlockRegistry fetches raw content-addressed blocks from a remote block-registry-service.
// Satisfied directly by github.com/qall-project/qall-registry/client/go/pkg/client.GrpcRegistryClient.
type BlockRegistry interface {
	GetBlock(ctx context.Context, hash string) ([]byte, error)
}

// BlockWorkspace provides stateless, local-first access to IPLD blocks with optional remote
// fallback, CID integrity checks, and recursive DAG fetching for tasks and workers.
type BlockWorkspace interface {
	LocalDir() string
	HasRemote() bool
	GetBlock(ctx context.Context, hash string) ([]byte, error)
	Fetch(ctx context.Context, rootHashes []string, onFetch func(rootHash string)) ([]string, error)
	GetTaskPayload(ctx context.Context, taskHash string) (dataobj.TaskPayload, error)
	GetWorkerPayload(ctx context.Context, workerHash string) (dataobj.WorkerPayload, error)
	GetPayload(ctx context.Context, hash string) (dataobj.Payload, error)
}
