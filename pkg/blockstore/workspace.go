package blockstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"golang.org/x/sync/singleflight"

	datacodec "github.com/qall-project/qall-data/go/pkg/codec"
	dataobj "github.com/qall-project/qall-data/go/pkg/object"
)

const defaultFetchTimeout = 60 * time.Second

var (
	ErrBlockNotFound      = errors.New("block not found")
	ErrIntegrityViolation = errors.New("cryptographic integrity violation")
)

var (
	_ BlockWorkspace = (*Workspace)(nil)
	_ BlockRegistry  = (*Workspace)(nil)
)

// BlockRelPathFunc returns the relative path of a block inside LocalDir.
type BlockRelPathFunc func(hash string) string

// DefaultBlockRelPath matches Python's LocalBlockRegistryClient layout: blocks/<h[:2]>/<h[2:]>.
func DefaultBlockRelPath(hash string) string {
	if len(hash) > 2 {
		return filepath.Join("blocks", hash[:2], hash[2:])
	}
	return filepath.Join("blocks", hash)
}

type Config struct {
	LocalDir     string           // Defaults to $HOME/.cache/qall/block-registry
	Remote       BlockRegistry    // Optional; nil means local-only mode
	ReadOnly     bool             // When true, never writes fetched blocks to LocalDir
	FetchTimeout time.Duration    // Defaults to 60s
	BlockRelPath BlockRelPathFunc // Defaults to DefaultBlockRelPath
}

type Workspace struct {
	localDir     string
	remote       BlockRegistry
	readOnly     bool
	fetchTimeout time.Duration
	blockRelPath BlockRelPathFunc
	fetchGroup   singleflight.Group
}

func NewWorkspace(cfg Config) (*Workspace, error) {
	localDir := strings.TrimSpace(cfg.LocalDir)
	if localDir == "" {
		localDir = defaultLocalDir()
	}

	timeout := cfg.FetchTimeout
	if timeout <= 0 {
		timeout = defaultFetchTimeout
	}

	relPathFn := cfg.BlockRelPath
	if relPathFn == nil {
		relPathFn = DefaultBlockRelPath
	}

	if !cfg.ReadOnly {
		if err := os.MkdirAll(localDir, 0o755); err != nil {
			return nil, fmt.Errorf("create local block registry dir %q: %w", localDir, err)
		}
	}

	return &Workspace{
		localDir:     localDir,
		remote:       cfg.Remote,
		readOnly:     cfg.ReadOnly,
		fetchTimeout: timeout,
		blockRelPath: relPathFn,
	}, nil
}

func (w *Workspace) LocalDir() string {
	return w.localDir
}

func (w *Workspace) HasRemote() bool {
	return w.remote != nil
}

func (w *Workspace) canWrite() bool {
	return w.remote != nil && !w.readOnly
}

// GetBlock reads a block from LocalDir first and verifies its CID.
// If missing (or corrupted) and Remote is configured, it fetches from Remote,
// verifies the CID, and writes it atomically to LocalDir when writable.
func (w *Workspace) GetBlock(ctx context.Context, hash string) ([]byte, error) {
	return w.getBlock(ctx, hash, nil)
}

func (w *Workspace) getBlock(ctx context.Context, hash string, onRemoteFetch func()) ([]byte, error) {
	if err := validateSafeID("block_hash", hash); err != nil {
		return nil, err
	}

	expectedCID, err := parseExpectedCID(hash)
	if err != nil {
		return nil, err
	}

	// Fast path: local disk hit with integrity verification.
	data, err := w.readAndVerifyLocal(expectedCID, hash)
	if err == nil {
		return data, nil
	}

	if w.remote == nil {
		return nil, err
	}

	// Slow path: deduplicated remote fetch (also self-heals corrupted local files).
	ch := w.fetchGroup.DoChan(hash, func() (any, error) {
		if localData, localErr := w.readAndVerifyLocal(expectedCID, hash); localErr == nil {
			return localData, nil
		}

		if onRemoteFetch != nil {
			onRemoteFetch()
		}

		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.fetchTimeout)
		defer cancel()

		remoteData, fetchErr := w.remote.GetBlock(fetchCtx, hash)
		if fetchErr != nil {
			return nil, fmt.Errorf("fetch block %s: %w", hash, fetchErr)
		}

		if err := verifyCIDDigest(expectedCID, hash, remoteData); err != nil {
			return nil, err
		}

		if w.canWrite() {
			if err := writeFileAtomic(w.blockPath(hash), remoteData); err != nil {
				return nil, fmt.Errorf("write local block %s: %w", hash, err)
			}
		}

		return remoteData, nil
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.([]byte), nil
	}
}

// Fetch recursively traverses every DAG reachable from rootHashes (TaskNode and WorkerNode),
// ensuring all blocks exist locally (or fetching missing ones from Remote).
func (w *Workspace) Fetch(ctx context.Context, rootHashes []string, onFetch func(rootHash string)) ([]string, error) {
	roots := uniqueNonEmpty(rootHashes)
	if len(roots) == 0 {
		return nil, nil
	}

	visited := make(map[string]struct{})
	collected := make([]string, 0, len(roots))

	for _, root := range roots {
		var notified atomic.Bool
		notifyOnce := func() {
			if onFetch != nil && notified.CompareAndSwap(false, true) {
				onFetch(root)
			}
		}

		queue := []string{root}
		for len(queue) > 0 {
			h := queue[0]
			queue = queue[1:]

			if _, seen := visited[h]; seen {
				continue
			}
			visited[h] = struct{}{}

			raw, err := w.getBlock(ctx, h, notifyOnce)
			if err != nil {
				return nil, err
			}

			collected = append(collected, h)

			for _, ref := range extractBlockRefs(h, raw) {
				if _, seen := visited[ref]; !seen {
					queue = append(queue, ref)
				}
			}
		}
	}

	return collected, nil
}

// GetTaskPayload resolves a task_node block to its TaskPayload block.
func (w *Workspace) GetTaskPayload(ctx context.Context, taskHash string) (dataobj.TaskPayload, error) {
	raw, err := w.GetBlock(ctx, taskHash)
	if err != nil {
		return dataobj.TaskPayload{}, err
	}
	return w.taskPayloadFromNodeBlock(ctx, taskHash, raw)
}

// GetWorkerPayload resolves a worker_node block to its WorkerPayload block.
func (w *Workspace) GetWorkerPayload(ctx context.Context, workerHash string) (dataobj.WorkerPayload, error) {
	raw, err := w.GetBlock(ctx, workerHash)
	if err != nil {
		return dataobj.WorkerPayload{}, err
	}
	return w.workerPayloadFromNodeBlock(ctx, workerHash, raw)
}

// GetPayload resolves either a task_node or worker_node block into a Payload for qall-builder.
func (w *Workspace) GetPayload(ctx context.Context, hash string) (dataobj.Payload, error) {
	raw, err := w.GetBlock(ctx, hash)
	if err != nil {
		return dataobj.Payload{}, err
	}

	data, err := datacodec.DefaultCodec.DecodeMap(raw)
	if err != nil {
		return dataobj.Payload{}, fmt.Errorf("decode block %s: %w", hash, err)
	}

	switch blockType, _ := data["type"].(string); blockType {
	case dataobj.TypeTaskNode:
		tp, err := w.taskPayloadFromNodeBlock(ctx, hash, raw)
		if err != nil {
			return dataobj.Payload{}, err
		}
		return tp.ToPayload(), nil
	case dataobj.TypeWorkerNode:
		wp, err := w.workerPayloadFromNodeBlock(ctx, hash, raw)
		if err != nil {
			return dataobj.Payload{}, err
		}
		return wp.ToPayload(), nil
	default:
		return dataobj.Payload{}, fmt.Errorf("unsupported buildable node type %q for block %s", blockType, hash)
	}
}

func (w *Workspace) taskPayloadFromNodeBlock(ctx context.Context, taskHash string, raw []byte) (dataobj.TaskPayload, error) {
	data, err := datacodec.DefaultCodec.DecodeMap(raw)
	if err != nil {
		return dataobj.TaskPayload{}, fmt.Errorf("decode task block %s: %w", taskHash, err)
	}

	switch blockType, _ := data["type"].(string); blockType {
	case dataobj.TypeTaskNode:
		node, err := dataobj.TaskNodeFromBlock(dataobj.Block{Hash: taskHash, Data: raw}, datacodec.DefaultCodec)
		if err != nil {
			return dataobj.TaskPayload{}, err
		}
		if strings.TrimSpace(node.PayloadHash) == "" {
			return dataobj.TaskPayload{}, fmt.Errorf("'payload_hash' missing in task_node %s", taskHash)
		}
		payloadRaw, err := w.GetBlock(ctx, node.PayloadHash)
		if err != nil {
			return dataobj.TaskPayload{}, err
		}
		return dataobj.TaskPayloadFromBlock(dataobj.Block{Hash: node.PayloadHash, Data: payloadRaw}, datacodec.DefaultCodec)
	case dataobj.TypeTaskPayload:
		return dataobj.TaskPayload{}, fmt.Errorf("invalid hash reference: encountered task_payload %s without a parent task_node", taskHash)
	default:
		return dataobj.TaskPayload{}, fmt.Errorf("unsupported IPLD block type %q for task %s", blockType, taskHash)
	}
}

func (w *Workspace) workerPayloadFromNodeBlock(ctx context.Context, workerHash string, raw []byte) (dataobj.WorkerPayload, error) {
	data, err := datacodec.DefaultCodec.DecodeMap(raw)
	if err != nil {
		return dataobj.WorkerPayload{}, fmt.Errorf("decode worker block %s: %w", workerHash, err)
	}

	switch blockType, _ := data["type"].(string); blockType {
	case dataobj.TypeWorkerNode:
		node, err := dataobj.WorkerNodeFromBlock(dataobj.Block{Hash: workerHash, Data: raw}, datacodec.DefaultCodec)
		if err != nil {
			return dataobj.WorkerPayload{}, err
		}
		if strings.TrimSpace(node.PayloadHash) == "" {
			return dataobj.WorkerPayload{}, fmt.Errorf("'payload_hash' missing in worker_node %s", workerHash)
		}
		payloadRaw, err := w.GetBlock(ctx, node.PayloadHash)
		if err != nil {
			return dataobj.WorkerPayload{}, err
		}
		return dataobj.WorkerPayloadFromBlock(dataobj.Block{Hash: node.PayloadHash, Data: payloadRaw}, datacodec.DefaultCodec)
	case dataobj.TypeWorkerPayload:
		return dataobj.WorkerPayload{}, fmt.Errorf("invalid hash reference: encountered worker_payload %s without a parent worker_node", workerHash)
	default:
		return dataobj.WorkerPayload{}, fmt.Errorf("unsupported IPLD block type %q for worker %s", blockType, workerHash)
	}
}

func (w *Workspace) readAndVerifyLocal(expectedCID cid.Cid, hash string) ([]byte, error) {
	data, err := os.ReadFile(w.blockPath(hash))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrBlockNotFound, hash)
		}
		return nil, fmt.Errorf("read local block %s: %w", hash, err)
	}

	if err := verifyCIDDigest(expectedCID, hash, data); err != nil {
		return nil, err
	}

	return data, nil
}

func (w *Workspace) blockPath(hash string) string {
	return filepath.Join(w.localDir, w.blockRelPath(hash))
}

func extractBlockRefs(hash string, raw []byte) []string {
	data, err := datacodec.DefaultCodec.DecodeMap(raw)
	if err != nil {
		return nil
	}

	blk := dataobj.Block{Hash: hash, Data: raw}
	blockType, _ := data["type"].(string)

	switch blockType {
	case dataobj.TypeTaskNode:
		node, err := dataobj.TaskNodeFromBlock(blk, datacodec.DefaultCodec)
		if err != nil {
			return nil
		}

		var refs []string
		if node.PayloadHash != "" {
			refs = append(refs, node.PayloadHash)
		}
		for _, childHash := range node.Children {
			if childHash != "" {
				refs = append(refs, childHash)
			}
		}
		slices.Sort(refs)
		return refs

	case dataobj.TypeWorkerNode:
		node, err := dataobj.WorkerNodeFromBlock(blk, datacodec.DefaultCodec)
		if err != nil || node.PayloadHash == "" {
			return nil
		}
		return []string{node.PayloadHash}

	default:
		return nil
	}
}

// VerifyCID checks that expectedHash is a valid SHA2-256 CID and matches data.
func VerifyCID(data []byte, expectedHash string) error {
	expectedCID, err := parseExpectedCID(expectedHash)
	if err != nil {
		return err
	}
	return verifyCIDDigest(expectedCID, expectedHash, data)
}

func parseExpectedCID(expectedHash string) (cid.Cid, error) {
	c, err := cid.Decode(expectedHash)
	if err != nil {
		return cid.Undef, fmt.Errorf("%w: invalid CID %q: %w", ErrIntegrityViolation, expectedHash, err)
	}

	prefix := c.Prefix()
	if prefix.MhType != mh.SHA2_256 {
		return cid.Undef, fmt.Errorf(
			"%w: unsupported hash algorithm 0x%x for CID %q (expected sha2-256)",
			ErrIntegrityViolation,
			prefix.MhType,
			expectedHash,
		)
	}

	if prefix.MhLength != sha256.Size {
		return cid.Undef, fmt.Errorf(
			"%w: invalid sha2-256 digest length %d for CID %q (expected %d)",
			ErrIntegrityViolation,
			prefix.MhLength,
			expectedHash,
			sha256.Size,
		)
	}

	return c, nil
}

func verifyCIDDigest(expectedCID cid.Cid, expectedHash string, data []byte) error {
	computedCID, err := expectedCID.Prefix().Sum(data)
	if err != nil {
		return fmt.Errorf("%w: compute CID for %q: %w", ErrIntegrityViolation, expectedHash, err)
	}

	if !computedCID.Equals(expectedCID) {
		return fmt.Errorf("%w: expected %s, got %s", ErrIntegrityViolation, expectedCID.String(), computedCID.String())
	}

	return nil
}

func writeFileAtomic(dst string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-block-*")
	if err != nil {
		return err
	}

	tmpName := tmp.Name()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}

	if err := tmp.Chmod(0o444); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}

	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}

	return os.Rename(tmpName, dst)
}

func defaultLocalDir() string {
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".cache", "qall", "block-registry")
	}
	return filepath.Join(".cache", "qall", "block-registry")
}

func uniqueNonEmpty(items []string) []string {
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))

	for _, item := range items {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}

	return out
}

func validateSafeID(field, val string) error {
	if val == "" || val == "." || val == ".." {
		return fmt.Errorf("%s %q is invalid", field, val)
	}
	if strings.ContainsAny(val, `/\`) {
		return fmt.Errorf("%s %q must not contain path separators", field, val)
	}
	for _, r := range val {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%s %q must not contain control characters", field, val)
		}
	}
	return nil
}
