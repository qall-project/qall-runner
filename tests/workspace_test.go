package tests

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dataobj "github.com/qall-project/qall-data/go/pkg/object"
	"github.com/qall-project/qall-runner/pkg/blockstore"
)

var _ blockstore.BlockWorkspace = (*blockstore.Workspace)(nil)

type stubBlockRegistry struct {
	mu      sync.Mutex
	blocks  map[string][]byte
	delay   time.Duration
	err     error
	fetches map[string]int
}

func newStubBlockRegistry(blocks map[string][]byte) *stubBlockRegistry {
	return &stubBlockRegistry{
		blocks:  blocks,
		fetches: make(map[string]int),
	}
}

func (r *stubBlockRegistry) GetBlock(ctx context.Context, hash string) ([]byte, error) {
	if r.delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(r.delay):
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.fetches[hash]++

	if r.err != nil {
		return nil, r.err
	}

	data, ok := r.blocks[hash]
	if !ok {
		return nil, errors.New("block not found: " + hash)
	}

	return append([]byte(nil), data...), nil
}

func (r *stubBlockRegistry) fetchCount(hash string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fetches[hash]
}

func mustTaskPayloadBlock(t *testing.T, code string) dataobj.Block {
	t.Helper()

	blk, err := (dataobj.TaskPayload{
		Code:       code,
		CodeFormat: "qall v1",
		Environment: dataobj.TaskEnvironment{
			Image:        "python:3.12-slim",
			Requirements: []string{"numpy"},
		},
	}).ToBlock(nil)
	if err != nil {
		t.Fatalf("encode TaskPayload: %v", err)
	}

	return blk
}

func mustTaskNodeBlock(t *testing.T, payloadHash string, children map[string]string) dataobj.Block {
	t.Helper()

	node := dataobj.NewTaskNode(payloadHash)
	if children != nil {
		node.Children = children
	}

	blk, err := node.ToBlock(nil)
	if err != nil {
		t.Fatalf("encode TaskNode: %v", err)
	}

	return blk
}

func mustWorkerPayloadBlock(t *testing.T, code string) dataobj.Block {
	t.Helper()

	blk, err := (dataobj.WorkerPayload{
		Code:       code,
		CodeFormat: "qall v1",
		Environment: dataobj.WorkerEnvironment{
			Image:        "python:3.12-slim",
			Requirements: []string{"qiskit"},
		}.ToMap(),
	}).ToBlock(nil)
	if err != nil {
		t.Fatalf("encode WorkerPayload: %v", err)
	}

	return blk
}

func mustWorkerNodeBlock(t *testing.T, payloadHash string) dataobj.Block {
	t.Helper()

	blk, err := (dataobj.WorkerNode{
		PayloadHash: payloadHash,
		Metadata: dataobj.WorkerMetadata{
			Name:     "worker-test",
			Provider: "local",
		}.ToMap(),
	}).ToBlock(nil)
	if err != nil {
		t.Fatalf("encode WorkerNode: %v", err)
	}

	return blk
}

func cachePathFor(stateDir, hash string) string {
	prefix := hash
	if len(prefix) > 2 {
		prefix = prefix[:2]
	}

	return filepath.Join(stateDir, "cache", "blocks", prefix, hash)
}

func TestWorkspace_ValidationErrors(t *testing.T) {
	if _, err := blockstore.NewWorkspace(nil, blockstore.Config{StateDir: t.TempDir()}); err == nil {
		t.Fatal("expected error when registry is nil")
	}

	ws, err := blockstore.NewWorkspace(newStubBlockRegistry(nil), blockstore.Config{StateDir: t.TempDir()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	invalidIDs := []string{"", ".", "..", "../escape", "a/b", `a\b`, "bad\nid"}

	for _, id := range invalidIDs {
		if _, err := ws.Materialize(context.Background(), id, []string{"root"}, nil); err == nil {
			t.Errorf("expected error for invalid run_id %q", id)
		}

		if err := ws.Stage(context.Background(), []string{id}, nil); id != "" && err == nil {
			t.Errorf("expected error for invalid block_hash %q", id)
		}
	}
}

func TestWorkspace_StageAndMaterializeDAG(t *testing.T) {
	payloadA := mustTaskPayloadBlock(t, "print('a')")
	payloadB := mustTaskPayloadBlock(t, "print('b')")
	childNode := mustTaskNodeBlock(t, payloadB.Hash, nil)
	rootNode := mustTaskNodeBlock(t, payloadA.Hash, map[string]string{"child": childNode.Hash})

	workerPayload := mustWorkerPayloadBlock(t, "serve()")
	workerNode := mustWorkerNodeBlock(t, workerPayload.Hash)

	artifactHash := "raw_artifact_1"
	artifactBytes := []byte("binary-artifact-content")

	blocks := map[string][]byte{
		rootNode.Hash:      rootNode.Data,
		childNode.Hash:     childNode.Data,
		payloadA.Hash:      payloadA.Data,
		payloadB.Hash:      payloadB.Data,
		workerNode.Hash:    workerNode.Data,
		workerPayload.Hash: workerPayload.Data,
		artifactHash:       artifactBytes,
	}

	reg := newStubBlockRegistry(blocks)
	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	var fetchedRoots []string
	onFetch := func(root string) {
		fetchedRoots = append(fetchedRoots, root)
	}

	// Stage downloads TaskNode + WorkerNode DAGs and raw artifact, invoking onFetch once per root.
	if err := ws.Stage(context.Background(), []string{rootNode.Hash, workerNode.Hash, artifactHash, ""}, onFetch); err != nil {
		t.Fatalf("Stage failed: %v", err)
	}

	if len(fetchedRoots) != 3 {
		t.Fatalf("expected 3 onFetch notifications, got %v", fetchedRoots)
	}

	for h := range blocks {
		if got := reg.fetchCount(h); got != 1 {
			t.Fatalf("expected 1 fetch for %s, got %d", h, got)
		}
	}

	// Materialize hits local cache without calling the registry or onFetch again.
	var secondFetchCalled atomic.Bool
	regDir, err := ws.Materialize(context.Background(), "run-1", []string{rootNode.Hash, workerNode.Hash, artifactHash}, func(string) {
		secondFetchCalled.Store(true)
	})
	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}

	if secondFetchCalled.Load() {
		t.Fatal("expected cache hit with no remote fetch callback")
	}

	for h, want := range blocks {
		p := filepath.Join(regDir, blockstore.DefaultBlockRelPath(h))
		got, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("expected materialized block %s at %s: %v", h, p, err)
		}

		if !bytes.Equal(got, want) {
			t.Fatalf("block %s content mismatch", h)
		}
	}
}

func TestWorkspace_ConcurrentSingleflightDeduplication(t *testing.T) {
	sharedPayload := mustTaskPayloadBlock(t, "pass")
	sharedRoot := mustTaskNodeBlock(t, sharedPayload.Hash, nil)

	reg := newStubBlockRegistry(map[string][]byte{
		sharedRoot.Hash:    sharedRoot.Data,
		sharedPayload.Hash: sharedPayload.Data,
	})
	reg.delay = 30 * time.Millisecond

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 6
	var wg sync.WaitGroup
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = ws.Stage(context.Background(), []string{sharedRoot.Hash}, nil)
		}(i)
	}

	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d failed: %v", i, err)
		}
	}

	if got := reg.fetchCount(sharedRoot.Hash); got != 1 {
		t.Fatalf("expected singleflight to deduplicate shared_root fetches to 1, got %d", got)
	}

	if got := reg.fetchCount(sharedPayload.Hash); got != 1 {
		t.Fatalf("expected singleflight to deduplicate shared_payload fetches to 1, got %d", got)
	}
}

func TestWorkspace_RefCountedEvictionProtectsActiveRuns(t *testing.T) {
	stateDir := t.TempDir()

	sharedLeaf := mustTaskPayloadBlock(t, "return 'shared'")
	leaf1 := mustTaskPayloadBlock(t, "return 'only-1'")
	leaf2 := mustTaskPayloadBlock(t, "return 'only-2'")
	child1 := mustTaskNodeBlock(t, leaf1.Hash, nil)
	child2 := mustTaskNodeBlock(t, leaf2.Hash, nil)
	root1 := mustTaskNodeBlock(t, sharedLeaf.Hash, map[string]string{"only1": child1.Hash})
	root2 := mustTaskNodeBlock(t, sharedLeaf.Hash, map[string]string{"only2": child2.Hash})

	reg := newStubBlockRegistry(map[string][]byte{
		root1.Hash:      root1.Data,
		root2.Hash:      root2.Data,
		child1.Hash:     child1.Data,
		child2.Hash:     child2.Data,
		leaf1.Hash:      leaf1.Data,
		leaf2.Hash:      leaf2.Data,
		sharedLeaf.Hash: sharedLeaf.Data,
	})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: stateDir})
	if err != nil {
		t.Fatal(err)
	}

	dir1, err := ws.Materialize(context.Background(), "run-1", []string{root1.Hash}, nil)
	if err != nil {
		t.Fatal(err)
	}

	dir2, err := ws.Materialize(context.Background(), "run-2", []string{root2.Hash}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Finish run-1 and evict root1: leaf1/child1/root1 are evicted, sharedLeaf must survive for run-2.
	if err := ws.ReleaseRun("run-1"); err != nil {
		t.Fatalf("ReleaseRun(run-1) failed: %v", err)
	}

	if _, err := os.Stat(dir1); !os.IsNotExist(err) {
		t.Fatalf("expected run-1 registry dir %s to be deleted", dir1)
	}

	if err := ws.EvictRoots([]string{root1.Hash}); err != nil {
		t.Fatalf("EvictRoots(root1) failed: %v", err)
	}

	for _, evicted := range []string{root1.Hash, child1.Hash, leaf1.Hash} {
		if _, err := os.Stat(cachePathFor(stateDir, evicted)); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be evicted from cache", evicted)
		}
	}

	sharedCache := cachePathFor(stateDir, sharedLeaf.Hash)
	if _, err := os.Stat(sharedCache); err != nil {
		t.Fatalf("expected shared_leaf to remain cached while run-2 holds a lease: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir2, blockstore.DefaultBlockRelPath(sharedLeaf.Hash))); err != nil {
		t.Fatalf("expected shared_leaf to remain readable in run-2 dir: %v", err)
	}

	// Release run-2 and evict root2 -> sharedLeaf, root2, child2, leaf2 are all evicted.
	if err := ws.ReleaseRun("run-2"); err != nil {
		t.Fatalf("ReleaseRun(run-2) failed: %v", err)
	}

	if err := ws.EvictRoots([]string{root2.Hash}); err != nil {
		t.Fatalf("EvictRoots(root2) failed: %v", err)
	}

	for _, evicted := range []string{sharedLeaf.Hash, root2.Hash, child2.Hash, leaf2.Hash} {
		if _, err := os.Stat(cachePathFor(stateDir, evicted)); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be evicted once all leases are released", evicted)
		}
	}
}

func TestWorkspace_ConcurrentMaterializeAndEvict(t *testing.T) {
	stateDir := t.TempDir()
	payload := mustTaskPayloadBlock(t, "return 42")
	root := mustTaskNodeBlock(t, payload.Hash, nil)

	reg := newStubBlockRegistry(map[string][]byte{
		root.Hash:    root.Data,
		payload.Hash: payload.Data,
	})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: stateDir})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var evictWG sync.WaitGroup
	evictWG.Add(1)
	go func() {
		defer evictWG.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				_ = ws.EvictRoots([]string{root.Hash})
				time.Sleep(time.Millisecond)
			}
		}
	}()

	const rounds = 20
	for i := 0; i < rounds; i++ {
		runID := fmt.Sprintf("run-%d", i)
		dir, err := ws.Materialize(context.Background(), runID, []string{root.Hash}, nil)
		if err != nil {
			cancel()
			evictWG.Wait()
			t.Fatalf("Materialize(%s) failed under concurrent eviction: %v", runID, err)
		}

		// While the lease is active, every block must exist in both the cache and the run dir.
		for _, h := range []string{root.Hash, payload.Hash} {
			if _, err := os.Stat(cachePathFor(stateDir, h)); err != nil {
				cancel()
				evictWG.Wait()
				t.Fatalf("leased block %s vanished from cache during %s: %v", h, runID, err)
			}
			if _, err := os.Stat(filepath.Join(dir, blockstore.DefaultBlockRelPath(h))); err != nil {
				cancel()
				evictWG.Wait()
				t.Fatalf("leased block %s missing in %s: %v", h, dir, err)
			}
		}

		if err := ws.ReleaseRun(runID); err != nil {
			cancel()
			evictWG.Wait()
			t.Fatalf("ReleaseRun(%s) failed: %v", runID, err)
		}
	}

	cancel()
	evictWG.Wait()
}

func TestWorkspace_CustomBlockRelPath(t *testing.T) {
	reg := newStubBlockRegistry(map[string][]byte{
		"abcdef1234": []byte("hello"),
	})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{
		StateDir: t.TempDir(),
		BlockRelPath: func(hash string) string {
			return filepath.Join("objects", hash[:2], hash)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	dir, err := ws.Materialize(context.Background(), "run-custom", []string{"abcdef1234"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(filepath.Join(dir, "objects", "ab", "abcdef1234"))
	if err != nil {
		t.Fatalf("expected block at custom rel path: %v", err)
	}

	if string(got) != "hello" {
		t.Fatalf("unexpected block content: %q", string(got))
	}
}
