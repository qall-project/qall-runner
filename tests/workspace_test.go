package tests

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func mustNodeJSON(t *testing.T, payloadHash string, children map[string]string) []byte {
	t.Helper()

	raw, err := json.Marshal(map[string]any{
		"payload_hash": payloadHash,
		"children":     children,
	})

	if err != nil {
		t.Fatal(err)
	}

	return raw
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
	reg := newStubBlockRegistry(map[string][]byte{
		"root_node":  mustNodeJSON(t, "payload_a", map[string]string{"child": "child_node"}),
		"child_node": mustNodeJSON(t, "payload_b", nil),
		"payload_a":  []byte(`{"type":"task","code":"print(1)"}`),
		"payload_b":  []byte(`{"type":"worker","code":"print(2)"}`),
		"artifact_1": []byte(`{"theta":0.5}`),
	})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: t.TempDir()})

	if err != nil {
		t.Fatal(err)
	}

	var fetchedRoots []string
	onFetch := func(root string) {
		fetchedRoots = append(fetchedRoots, root)
	}

	// Stage downloads the whole tree once and invokes onFetch once per uncached root.
	if err := ws.Stage(context.Background(), []string{"root_node", "artifact_1", ""}, onFetch); err != nil {
		t.Fatalf("Stage failed: %v", err)
	}

	if len(fetchedRoots) != 2 {
		t.Fatalf("expected 2 onFetch notifications, got %v", fetchedRoots)
	}

	for _, h := range []string{"root_node", "child_node", "payload_a", "payload_b", "artifact_1"} {
		if got := reg.fetchCount(h); got != 1 {
			t.Fatalf("expected 1 fetch for %s, got %d", h, got)
		}
	}

	// Materialize hits local cache without calling the registry or onFetch again.
	var secondFetchCalled atomic.Bool
	regDir, err := ws.Materialize(context.Background(), "run-1", []string{"root_node", "artifact_1"}, func(string) {
		secondFetchCalled.Store(true)
	})

	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}

	if secondFetchCalled.Load() {
		t.Fatal("expected cache hit with no remote fetch callback")
	}

	for _, h := range []string{"root_node", "child_node", "payload_a", "payload_b", "artifact_1"} {
		p := filepath.Join(regDir, blockstore.DefaultBlockRelPath(h))
		data, err := os.ReadFile(p)

		if err != nil {
			t.Fatalf("expected materialized block %s at %s: %v", h, p, err)
		}

		if string(data) != string(reg.blocks[h]) {
			t.Fatalf("block %s content mismatch: got %q", h, string(data))
		}
	}
}

func TestWorkspace_ConcurrentSingleflightDeduplication(t *testing.T) {
	reg := newStubBlockRegistry(map[string][]byte{
		"shared_root":    mustNodeJSON(t, "shared_payload", nil),
		"shared_payload": []byte(`{"type":"task","code":"pass"}`),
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
			errs[idx] = ws.Stage(context.Background(), []string{"shared_root"}, nil)
		}(i)
	}

	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d failed: %v", i, err)
		}
	}

	if got := reg.fetchCount("shared_root"); got != 1 {
		t.Fatalf("expected singleflight to deduplicate shared_root fetches to 1, got %d", got)
	}

	if got := reg.fetchCount("shared_payload"); got != 1 {
		t.Fatalf("expected singleflight to deduplicate shared_payload fetches to 1, got %d", got)
	}
}

func TestWorkspace_RefCountedEvictionProtectsActiveRuns(t *testing.T) {
	stateDir := t.TempDir()
	reg := newStubBlockRegistry(map[string][]byte{
		"root_1":      mustNodeJSON(t, "shared_leaf", map[string]string{"only1": "leaf_1"}),
		"root_2":      mustNodeJSON(t, "shared_leaf", map[string]string{"only2": "leaf_2"}),
		"shared_leaf": []byte("shared"),
		"leaf_1":      []byte("only-1"),
		"leaf_2":      []byte("only-2"),
	})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: stateDir})

	if err != nil {
		t.Fatal(err)
	}

	dir1, err := ws.Materialize(context.Background(), "run-1", []string{"root_1"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	dir2, err := ws.Materialize(context.Background(), "run-2", []string{"root_2"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Finish run-1 and attempt to evict root_1: leaf_1 should be evicted, shared_leaf must survive for run-2.
	if err := ws.ReleaseRun("run-1"); err != nil {
		t.Fatalf("ReleaseRun(run-1) failed: %v", err)
	}

	if _, err := os.Stat(dir1); !os.IsNotExist(err) {
		t.Fatalf("expected run-1 registry dir %s to be deleted", dir1)
	}

	if err := ws.EvictRoots([]string{"root_1"}); err != nil {
		t.Fatalf("EvictRoots(root_1) failed: %v", err)
	}

	// leaf_1 is unleased -> evicted from cache.
	leaf1Cache := filepath.Join(stateDir, "cache", "blocks", "le", "leaf_1")
	if _, err := os.Stat(leaf1Cache); !os.IsNotExist(err) {
		t.Fatalf("expected leaf_1 to be evicted from cache")
	}

	// shared_leaf is still leased by run-2 -> preserved in cache and in run-2 mount.
	sharedCache := filepath.Join(stateDir, "cache", "blocks", "sh", "shared_leaf")
	if _, err := os.Stat(sharedCache); err != nil {
		t.Fatalf("expected shared_leaf to remain cached while run-2 holds a lease: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir2, blockstore.DefaultBlockRelPath("shared_leaf"))); err != nil {
		t.Fatalf("expected shared_leaf to remain readable in run-2 dir: %v", err)
	}

	// Release run-2 and evict root_2 -> shared_leaf and leaf_2 are now evicted.
	if err := ws.ReleaseRun("run-2"); err != nil {
		t.Fatalf("ReleaseRun(run-2) failed: %v", err)
	}

	if err := ws.EvictRoots([]string{"root_2"}); err != nil {
		t.Fatalf("EvictRoots(root_2) failed: %v", err)
	}

	if _, err := os.Stat(sharedCache); !os.IsNotExist(err) {
		t.Fatalf("expected shared_leaf to be evicted once all leases are released")
	}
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
