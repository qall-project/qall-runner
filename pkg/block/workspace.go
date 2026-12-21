package blockstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sync/singleflight"
)

// BlockRelPathFunc returns the relative path of a block inside a mounted /registry directory.
type BlockRelPathFunc func(hash string) string

func DefaultBlockRelPath(hash string) string {
	return filepath.Join("blocks", hash)
}

type Config struct {
	StateDir     string
	BlockRelPath BlockRelPathFunc
}

type blockNode struct {
	PayloadHash string            `json:"payload_hash"`
	Children    map[string]string `json:"children"`
}

type Workspace struct {
	registry     BlockRegistry
	cacheDir     string
	runsDir      string
	blockRelPath BlockRelPathFunc
	fetchGroup   singleflight.Group

	mu         sync.Mutex
	rootBlocks map[string][]string            // rootHash -> all transitive block hashes
	runLeases  map[string]map[string]struct{} // runID -> set of leased block hashes
	refCounts  map[string]int                 // blockHash -> active run lease count
}

func NewWorkspace(registry BlockRegistry, cfg Config) (*Workspace, error) {
	if registry == nil {
		return nil, fmt.Errorf("blockstore workspace: registry is required")
	}

	if strings.TrimSpace(cfg.StateDir) == "" {
		cfg.StateDir = "/tmp/qall/runner"
	}

	if cfg.BlockRelPath == nil {
		cfg.BlockRelPath = DefaultBlockRelPath
	}

	cacheDir := filepath.Join(cfg.StateDir, "cache", "blocks")
	runsDir := filepath.Join(cfg.StateDir, "runs")

	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, fmt.Errorf("create block cache dir: %w", err)
	}

	if err := os.MkdirAll(runsDir, 0o755); err != nil {
		return nil, fmt.Errorf("create runs dir: %w", err)
	}

	return &Workspace{
		registry:     registry,
		cacheDir:     cacheDir,
		runsDir:      runsDir,
		blockRelPath: cfg.BlockRelPath,
		rootBlocks:   make(map[string][]string),
		runLeases:    make(map[string]map[string]struct{}),
		refCounts:    make(map[string]int),
	}, nil
}

// Stage downloads all blocks reachable from rootHashes into the local cache without creating a run mount.
func (w *Workspace) Stage(ctx context.Context, rootHashes []string, onFetch func(rootHash string)) error {
	for _, root := range uniqueNonEmpty(rootHashes) {
		if _, err := w.ensureRootCached(ctx, root, onFetch); err != nil {
			return err
		}
	}

	return nil
}

// Materialize ensures all blocks for rootHashes are cached, acquires a lease for runID,
// and hardlinks (or copies) every block into an isolated <StateDir>/runs/<runID>/registry folder.
func (w *Workspace) Materialize(ctx context.Context, runID string, rootHashes []string, onFetch func(rootHash string)) (string, error) {
	if err := validateSafeID("run_id", runID); err != nil {
		return "", err
	}

	allHashes := make(map[string]struct{})

	for _, root := range uniqueNonEmpty(rootHashes) {
		hashes, err := w.ensureRootCached(ctx, root, onFetch)

		if err != nil {
			return "", err
		}

		for _, h := range hashes {
			allHashes[h] = struct{}{}
		}
	}

	registryDir := filepath.Join(w.runsDir, runID, "registry")

	if err := os.MkdirAll(registryDir, 0o755); err != nil {
		return "", fmt.Errorf("create run registry dir: %w", err)
	}

	w.acquireLease(runID, allHashes)

	for h := range allHashes {
		src := w.cacheBlockPath(h)
		dst := filepath.Join(registryDir, w.blockRelPath(h))

		if err := linkOrCopyFile(src, dst); err != nil {
			_ = w.ReleaseRun(runID)
			return "", fmt.Errorf("materialize block %s: %w", h, err)
		}
	}

	return registryDir, nil
}

// ReleaseRun removes the run's isolated /registry directory and releases its block leases.
func (w *Workspace) ReleaseRun(runID string) error {
	if err := validateSafeID("run_id", runID); err != nil {
		return err
	}

	runDir := filepath.Join(w.runsDir, runID)
	err := os.RemoveAll(runDir)

	w.mu.Lock()
	if leased, ok := w.runLeases[runID]; ok {
		for h := range leased {
			w.refCounts[h]--
			if w.refCounts[h] <= 0 {
				delete(w.refCounts, h)
			}
		}

		delete(w.runLeases, runID)
	}
	w.mu.Unlock()

	if err != nil {
		return fmt.Errorf("remove run workspace %s: %w", runID, err)
	}

	return nil
}

// EvictRoots deletes cached blocks belonging to rootHashes that have zero active run leases.
func (w *Workspace) EvictRoots(rootHashes []string) error {
	w.mu.Lock()
	var candidates []string

	for _, root := range uniqueNonEmpty(rootHashes) {
		hashes, ok := w.rootBlocks[root]

		if !ok {
			candidates = append(candidates, root)
			continue
		}

		candidates = append(candidates, hashes...)
		delete(w.rootBlocks, root)
	}

	var toDelete []string

	for _, h := range uniqueNonEmpty(candidates) {
		if w.refCounts[h] == 0 {
			toDelete = append(toDelete, h)
		}
	}
	w.mu.Unlock()

	for _, h := range toDelete {
		if err := os.Remove(w.cacheBlockPath(h)); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("evict cached block %s: %w", h, err)
		}
	}

	return nil
}

func (w *Workspace) ensureRootCached(ctx context.Context, rootHash string, onFetch func(rootHash string)) ([]string, error) {
	if err := validateSafeID("block_hash", rootHash); err != nil {
		return nil, err
	}

	w.mu.Lock()
	cached, ok := w.rootBlocks[rootHash]
	if ok && w.allFilesExistLocked(cached) {
		out := append([]string(nil), cached...)
		w.mu.Unlock()
		return out, nil
	}
	w.mu.Unlock()

	notified := false
	notifyOnce := func() {
		if !notified && onFetch != nil {
			notified = true
			onFetch(rootHash)
		}
	}

	visited := make(map[string]struct{})
	var collected []string

	var walk func(hash string) error
	walk = func(hash string) error {
		if hash == "" {
			return nil
		}

		if _, seen := visited[hash]; seen {
			return nil
		}

		if err := validateSafeID("block_hash", hash); err != nil {
			return err
		}

		visited[hash] = struct{}{}

		raw, err := w.fetchOrReadBlock(ctx, hash, notifyOnce)

		if err != nil {
			return err
		}

		collected = append(collected, hash)

		if node, isNode := tryDecodeNode(raw); isNode {
			if err := walk(node.PayloadHash); err != nil {
				return err
			}

			for _, childHash := range node.Children {
				if err := walk(childHash); err != nil {
					return err
				}
			}
		}

		return nil
	}

	if err := walk(rootHash); err != nil {
		return nil, err
	}

	w.mu.Lock()
	w.rootBlocks[rootHash] = append([]string(nil), collected...)
	w.mu.Unlock()

	return collected, nil
}

func (w *Workspace) fetchOrReadBlock(ctx context.Context, hash string, onRemoteFetch func()) ([]byte, error) {
	cachePath := w.cacheBlockPath(hash)

	if data, err := os.ReadFile(cachePath); err == nil {
		return data, nil
	}

	val, err, _ := w.fetchGroup.Do(hash, func() (any, error) {
		if data, readErr := os.ReadFile(cachePath); readErr == nil {
			return data, nil
		}

		onRemoteFetch()

		data, fetchErr := w.registry.GetBlock(ctx, hash)

		if fetchErr != nil {
			return nil, fmt.Errorf("fetch block %s: %w", hash, fetchErr)
		}

		if err := writeFileAtomic(cachePath, data); err != nil {
			return nil, fmt.Errorf("cache block %s: %w", hash, err)
		}

		return data, nil
	})

	if err != nil {
		return nil, err
	}

	return val.([]byte), nil
}

func (w *Workspace) acquireLease(runID string, hashes map[string]struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()

	existing, ok := w.runLeases[runID]

	if !ok {
		existing = make(map[string]struct{}, len(hashes))
		w.runLeases[runID] = existing
	}

	for h := range hashes {
		if _, alreadyLeased := existing[h]; !alreadyLeased {
			existing[h] = struct{}{}
			w.refCounts[h]++
		}
	}
}

func (w *Workspace) allFilesExistLocked(hashes []string) bool {
	if len(hashes) == 0 {
		return false
	}

	for _, h := range hashes {
		if _, err := os.Stat(w.cacheBlockPath(h)); err != nil {
			return false
		}
	}

	return true
}

func (w *Workspace) cacheBlockPath(hash string) string {
	prefix := hash
	if len(prefix) > 2 {
		prefix = prefix[:2]
	}

	return filepath.Join(w.cacheDir, prefix, hash)
}

func tryDecodeNode(raw []byte) (blockNode, bool) {
	trimmed := bytes.TrimSpace(raw)

	if len(trimmed) == 0 || trimmed[0] != '{' {
		return blockNode{}, false
	}

	var node blockNode

	if err := json.Unmarshal(trimmed, &node); err != nil {
		return blockNode{}, false
	}

	if node.PayloadHash == "" && len(node.Children) == 0 {
		return blockNode{}, false
	}

	return node, true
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

func linkOrCopyFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}

	if _, err := os.Stat(dst); err == nil {
		return nil
	}

	if err := os.Link(src, dst); err == nil {
		return nil
	}

	in, err := os.Open(src)

	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o444)

	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, in)
	return err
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
