package tests

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"

	dataobj "github.com/qall-project/qall-data/go/pkg/object"
	"github.com/qall-project/qall-runner/pkg/blockstore"
)

var (
	_ blockstore.BlockWorkspace = (*blockstore.Workspace)(nil)
	_ blockstore.BlockRegistry  = (*blockstore.Workspace)(nil)
)

type stubBlockRegistry struct {
	mu          sync.Mutex
	blocks      map[string][]byte
	err         error
	fetches     map[string]int
	onCallStart func(hash string)
	releaseCh   <-chan struct{}
}

func newStubBlockRegistry(blocks map[string][]byte) *stubBlockRegistry {
	return &stubBlockRegistry{
		blocks:  blocks,
		fetches: make(map[string]int),
	}
}

func (r *stubBlockRegistry) GetBlock(ctx context.Context, hash string) ([]byte, error) {
	r.mu.Lock()
	r.fetches[hash]++
	onStart := r.onCallStart
	release := r.releaseCh
	err := r.err
	data, ok := r.blocks[hash]
	r.mu.Unlock()

	if onStart != nil {
		onStart(hash)
	}

	if release != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
		}
	}

	if err != nil {
		return nil, err
	}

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

func (r *stubBlockRegistry) resetFetches() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fetches = make(map[string]int)
}

func mustRawBlock(t *testing.T, data []byte) dataobj.Block {
	t.Helper()

	c, err := (cid.Prefix{
		Version:  1,
		Codec:    cid.Raw,
		MhType:   mh.SHA2_256,
		MhLength: -1,
	}).Sum(data)
	if err != nil {
		t.Fatalf("compute raw CID: %v", err)
	}

	return dataobj.Block{Hash: c.String(), Data: data}
}

func mustTaskPayloadBlock(t *testing.T, code string) dataobj.Block {
	t.Helper()

	blk, err := (dataobj.TaskPayload{
		Code:       code,
		CodeFormat: "qall v1",
		Environment: dataobj.TaskEnvironment{
			Image:        "python:3.12-slim",
			Requirements: []string{"scipy", "numpy"},
		},
		Runtime: map[string]any{"qall_version": "0.4.2"},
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
			Image:        "python:3.12",
			Requirements: []string{"qiskit"},
		}.ToMap(),
		Runtime: map[string]any{"qall_version": "0.4.2"},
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

func localBlockPath(localDir, hash string) string {
	return filepath.Join(localDir, blockstore.DefaultBlockRelPath(hash))
}

func mustWriteLocalFile(t *testing.T, localDir, hash string, data []byte) string {
	t.Helper()

	p := localBlockPath(localDir, hash)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	return p
}

func TestWorkspace_ValidationAndReadOnlyNoMkdir(t *testing.T) {
	nonExistent := filepath.Join(t.TempDir(), "does-not-exist")

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: nonExistent,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("unexpected error creating read-only workspace: %v", err)
	}
	if ws.LocalDir() != nonExistent {
		t.Fatalf("expected LocalDir=%q, got %q", nonExistent, ws.LocalDir())
	}
	if ws.HasRemote() {
		t.Fatal("expected HasRemote() to be false")
	}
	if _, err := os.Stat(nonExistent); !os.IsNotExist(err) {
		t.Fatal("read-only workspace must not create LocalDir")
	}

	invalidIDs := []string{"", ".", "..", "../escape", "a/b", `a\b`, "bad\nid"}
	for _, id := range invalidIDs {
		if _, err := ws.GetBlock(context.Background(), id); err == nil {
			t.Errorf("expected error for invalid block_hash %q", id)
		}
	}
}

func TestWorkspace_LocalOnlyReadOnlyMode(t *testing.T) {
	localDir := t.TempDir()
	valid := mustTaskPayloadBlock(t, "print('local')")
	missing := mustTaskPayloadBlock(t, "print('missing')")
	corrupted := mustTaskPayloadBlock(t, "print('corrupted')")

	mustWriteLocalFile(t, localDir, valid.Hash, valid.Data)
	mustWriteLocalFile(t, localDir, corrupted.Hash, []byte("TAMPERED"))

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := ws.GetBlock(context.Background(), valid.Hash)
	if err != nil || !bytes.Equal(got, valid.Data) {
		t.Fatalf("expected valid local block, err=%v", err)
	}

	if _, err := ws.GetBlock(context.Background(), missing.Hash); !errors.Is(err, blockstore.ErrBlockNotFound) {
		t.Fatalf("expected ErrBlockNotFound, got %v", err)
	}

	if _, err := ws.GetBlock(context.Background(), corrupted.Hash); !errors.Is(err, blockstore.ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation for tampered local file, got %v", err)
	}
}

func TestWorkspace_RemoteFallbackWriteThrough(t *testing.T) {
	localDir := t.TempDir()
	blk := mustTaskPayloadBlock(t, "return 123")
	reg := newStubBlockRegistry(map[string][]byte{
		blk.Hash: blk.Data,
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
		ReadOnly: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ws.HasRemote() {
		t.Fatal("expected HasRemote() to be true")
	}

	// First read misses local disk, fetches from remote, and persists as 0444.
	got, err := ws.GetBlock(context.Background(), blk.Hash)
	if err != nil || !bytes.Equal(got, blk.Data) {
		t.Fatalf("GetBlock failed: err=%v", err)
	}
	if reg.fetchCount(blk.Hash) != 1 {
		t.Fatalf("expected 1 remote fetch, got %d", reg.fetchCount(blk.Hash))
	}

	p := localBlockPath(localDir, blk.Hash)
	info, err := os.Stat(p)
	if err != nil {
		t.Fatalf("expected block persisted at %s: %v", p, err)
	}
	if info.Mode().Perm() != 0o444 {
		t.Fatalf("expected persisted block mode 0444, got %o", info.Mode().Perm())
	}

	// Second read hits local cache with no extra remote call.
	got2, err := ws.GetBlock(context.Background(), blk.Hash)
	if err != nil || !bytes.Equal(got2, blk.Data) {
		t.Fatalf("second GetBlock failed: err=%v", err)
	}
	if reg.fetchCount(blk.Hash) != 1 {
		t.Fatalf("expected local cache hit (1 fetch total), got %d", reg.fetchCount(blk.Hash))
	}
}

func TestWorkspace_RemoteFallbackReadOnlyDoesNotWrite(t *testing.T) {
	localDir := t.TempDir()
	blk := mustTaskPayloadBlock(t, "return 'ephemeral'")
	reg := newStubBlockRegistry(map[string][]byte{
		blk.Hash: blk.Data,
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := ws.GetBlock(context.Background(), blk.Hash)
	if err != nil || !bytes.Equal(got, blk.Data) {
		t.Fatalf("GetBlock failed: err=%v", err)
	}
	if _, err := os.Stat(localBlockPath(localDir, blk.Hash)); !os.IsNotExist(err) {
		t.Fatal("read-only workspace must not persist fetched blocks to LocalDir")
	}
}

func TestWorkspace_SelfHealCorruptedLocalBlock(t *testing.T) {
	blk := mustTaskPayloadBlock(t, "return 'clean'")
	reg := newStubBlockRegistry(map[string][]byte{
		blk.Hash: blk.Data,
	})

	// 1. Writable workspace heals and overwrites the corrupted local file.
	rwDir := t.TempDir()
	rwPath := mustWriteLocalFile(t, rwDir, blk.Hash, []byte("CORRUPTED_LOCAL"))
	wsRW, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: rwDir,
		Remote:   reg,
		ReadOnly: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := wsRW.GetBlock(context.Background(), blk.Hash)
	if err != nil || !bytes.Equal(got, blk.Data) {
		t.Fatalf("expected self-healed block, err=%v", err)
	}
	onDisk, err := os.ReadFile(rwPath)
	if err != nil || !bytes.Equal(onDisk, blk.Data) {
		t.Fatalf("expected corrupted file on disk to be replaced with valid bytes, err=%v", err)
	}
	if _, err := wsRW.GetBlock(context.Background(), blk.Hash); err != nil {
		t.Fatal(err)
	}
	if reg.fetchCount(blk.Hash) != 1 {
		t.Fatalf("expected repaired file to be served from disk (1 fetch), got %d", reg.fetchCount(blk.Hash))
	}

	// 2. Read-only workspace returns valid remote bytes without mutating disk.
	roDir := t.TempDir()
	roPath := mustWriteLocalFile(t, roDir, blk.Hash, []byte("CORRUPTED_LOCAL"))
	reg.resetFetches()
	wsRO, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: roDir,
		Remote:   reg,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	gotRO, err := wsRO.GetBlock(context.Background(), blk.Hash)
	if err != nil || !bytes.Equal(gotRO, blk.Data) {
		t.Fatalf("expected valid remote bytes in read-only mode, err=%v", err)
	}
	stillCorrupted, err := os.ReadFile(roPath)
	if err != nil || string(stillCorrupted) != "CORRUPTED_LOCAL" {
		t.Fatalf("read-only workspace must not overwrite disk file, got %q (err=%v)", string(stillCorrupted), err)
	}
}

func TestWorkspace_FetchDAGTaskWorkerAndArtifact(t *testing.T) {
	sharedPayload := mustTaskPayloadBlock(t, "print('shared')")
	leafPayload := mustTaskPayloadBlock(t, "print('leaf')")
	childNode := mustTaskNodeBlock(t, leafPayload.Hash, nil)
	rootA := mustTaskNodeBlock(t, sharedPayload.Hash, map[string]string{"child": childNode.Hash})
	rootB := mustTaskNodeBlock(t, sharedPayload.Hash, map[string]string{"shared_child": childNode.Hash})
	workerPayload := mustWorkerPayloadBlock(t, "serve()")
	workerNode := mustWorkerNodeBlock(t, workerPayload.Hash)
	artifact := mustRawBlock(t, []byte("binary-artifact-content"))

	allBlocks := map[string][]byte{
		rootA.Hash:         rootA.Data,
		rootB.Hash:         rootB.Data,
		childNode.Hash:     childNode.Data,
		sharedPayload.Hash: sharedPayload.Data,
		leafPayload.Hash:   leafPayload.Data,
		workerNode.Hash:    workerNode.Data,
		workerPayload.Hash: workerPayload.Data,
		artifact.Hash:      artifact.Data,
	}

	reg := newStubBlockRegistry(allBlocks)
	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: t.TempDir(),
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	var notified []string
	collected, err := ws.Fetch(
		context.Background(),
		[]string{rootA.Hash, rootB.Hash, workerNode.Hash, artifact.Hash, "", "  "},
		func(rootHash string) {
			notified = append(notified, rootHash)
		},
	)
	if err != nil {
		t.Fatalf("Fetch failed: %v", err)
	}

	if len(collected) != len(allBlocks) {
		t.Fatalf("expected %d unique collected hashes, got %d: %v", len(allBlocks), len(collected), collected)
	}
	if !slices.Equal(notified, []string{rootA.Hash, rootB.Hash, workerNode.Hash, artifact.Hash}) {
		t.Fatalf("unexpected onFetch notifications: %v", notified)
	}
	for h := range allBlocks {
		if got := reg.fetchCount(h); got != 1 {
			t.Fatalf("expected exactly 1 remote fetch for %s, got %d", h, got)
		}
	}

	// Second Fetch must hit local cache cleanly without triggering onFetch.
	var secondNotify atomic.Bool
	if _, err := ws.Fetch(context.Background(), []string{rootA.Hash, workerNode.Hash, artifact.Hash}, func(string) {
		secondNotify.Store(true)
	}); err != nil {
		t.Fatalf("second Fetch failed: %v", err)
	}
	if secondNotify.Load() {
		t.Fatal("expected cache hit on second Fetch with no onFetch callback")
	}

	// Empty inputs return nil without error.
	empty, err := ws.Fetch(context.Background(), []string{"", "   "}, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("expected nil/empty result for blank roots, got %v (err=%v)", empty, err)
	}
}

func TestWorkspace_FetchRecoversMissingBlockStatelessly(t *testing.T) {
	localDir := t.TempDir()
	payloadA := mustTaskPayloadBlock(t, "a()")
	payloadB := mustTaskPayloadBlock(t, "b()")
	childNode := mustTaskNodeBlock(t, payloadB.Hash, nil)
	rootNode := mustTaskNodeBlock(t, payloadA.Hash, map[string]string{"child": childNode.Hash})

	reg := newStubBlockRegistry(map[string][]byte{
		rootNode.Hash:  rootNode.Data,
		childNode.Hash: childNode.Data,
		payloadA.Hash:  payloadA.Data,
		payloadB.Hash:  payloadB.Data,
	})

	ws1, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ws1.Fetch(context.Background(), []string{rootNode.Hash}, nil); err != nil {
		t.Fatal(err)
	}

	// Simulate crash/restart and partial loss of local cache blocks.
	if err := os.Remove(localBlockPath(localDir, childNode.Hash)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(localBlockPath(localDir, payloadB.Hash)); err != nil {
		t.Fatal(err)
	}
	reg.resetFetches()

	ws2, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ws2.Fetch(context.Background(), []string{rootNode.Hash}, nil); err != nil {
		t.Fatalf("recovery Fetch failed: %v", err)
	}

	// Only missing blocks are re-fetched; intact ones stay local.
	if reg.fetchCount(rootNode.Hash) != 0 || reg.fetchCount(payloadA.Hash) != 0 {
		t.Fatalf("expected intact blocks not to be re-fetched: root=%d payloadA=%d",
			reg.fetchCount(rootNode.Hash), reg.fetchCount(payloadA.Hash))
	}
	if reg.fetchCount(childNode.Hash) != 1 || reg.fetchCount(payloadB.Hash) != 1 {
		t.Fatalf("expected missing blocks to be re-fetched once: child=%d payloadB=%d",
			reg.fetchCount(childNode.Hash), reg.fetchCount(payloadB.Hash))
	}
}

func TestWorkspace_ConcurrentSingleflightDeduplication(t *testing.T) {
	blk := mustTaskPayloadBlock(t, "pass")
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once

	reg := newStubBlockRegistry(map[string][]byte{blk.Hash: blk.Data})
	reg.onCallStart = func(string) {
		once.Do(func() { close(started) })
	}
	reg.releaseCh = release

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: t.TempDir(),
		Remote:   reg,
	})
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
			_, errs[idx] = ws.GetBlock(context.Background(), blk.Hash)
		}(i)
	}

	<-started
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d failed: %v", i, err)
		}
	}
	if got := reg.fetchCount(blk.Hash); got != 1 {
		t.Fatalf("expected singleflight to deduplicate remote fetches to 1, got %d", got)
	}
}

func TestWorkspace_SingleflightCancellationIsolation(t *testing.T) {
	localDir := t.TempDir()
	blk := mustTaskPayloadBlock(t, "return 'survive'")
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once

	reg := newStubBlockRegistry(map[string][]byte{blk.Hash: blk.Data})
	reg.onCallStart = func(string) {
		once.Do(func() { close(started) })
	}
	reg.releaseCh = release

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	var (
		err1 error
		got2 []byte
		err2 error
		wg   sync.WaitGroup
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err1 = ws.GetBlock(ctx1, blk.Hash)
	}()

	<-started
	go func() {
		defer wg.Done()
		got2, err2 = ws.GetBlock(context.Background(), blk.Hash)
	}()

	// Give goroutine 2 a moment to subscribe to the in-flight DoChan before canceling caller 1.
	time.Sleep(15 * time.Millisecond)
	cancel1()
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()

	if !errors.Is(err1, context.Canceled) {
		t.Fatalf("expected canceled caller to get context.Canceled, got %v", err1)
	}
	if err2 != nil || !bytes.Equal(got2, blk.Data) {
		t.Fatalf("expected second caller to succeed despite caller 1 cancellation, err=%v", err2)
	}
	if got := reg.fetchCount(blk.Hash); got != 1 {
		t.Fatalf("expected 1 remote fetch, got %d", got)
	}
	if _, err := os.Stat(localBlockPath(localDir, blk.Hash)); err != nil {
		t.Fatalf("expected fetched block to be persisted despite caller 1 cancellation: %v", err)
	}
}

func TestWorkspace_GetPayloadsAndPayload(t *testing.T) {
	tp := mustTaskPayloadBlock(t, "run_task()")
	tn := mustTaskNodeBlock(t, tp.Hash, nil)
	wp := mustWorkerPayloadBlock(t, "serve_worker()")
	wn := mustWorkerNodeBlock(t, wp.Hash)
	emptyNode := mustTaskNodeBlock(t, "", nil)

	reg := newStubBlockRegistry(map[string][]byte{
		tp.Hash:        tp.Data,
		tn.Hash:        tn.Data,
		wp.Hash:        wp.Data,
		wn.Hash:        wn.Data,
		emptyNode.Hash: emptyNode.Data,
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: t.TempDir(),
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	gotTP, err := ws.GetTaskPayload(ctx, tn.Hash)
	if err != nil {
		t.Fatalf("GetTaskPayload failed: %v", err)
	}
	if gotTP.Code != "run_task()" || !slices.Equal(gotTP.Environment.Requirements, []string{"numpy", "scipy"}) {
		t.Fatalf("unexpected TaskPayload: %+v", gotTP)
	}

	taskBP, err := ws.GetPayload(ctx, tn.Hash)
	if err != nil {
		t.Fatalf("GetPayload(task) failed: %v", err)
	}
	if taskBP.Type != dataobj.TypeTaskPayload ||
		taskBP.Image != "python:3.12-slim" ||
		taskBP.RuntimeQallVersion != "0.4.2" ||
		!slices.Equal(taskBP.Requirements, []string{"numpy", "scipy"}) {
		t.Fatalf("unexpected task Payload: %+v", taskBP)
	}

	gotWP, err := ws.GetWorkerPayload(ctx, wn.Hash)
	if err != nil {
		t.Fatalf("GetWorkerPayload failed: %v", err)
	}
	if gotWP.Code != "serve_worker()" {
		t.Fatalf("unexpected WorkerPayload: %+v", gotWP)
	}

	workerBP, err := ws.GetPayload(ctx, wn.Hash)
	if err != nil {
		t.Fatalf("GetPayload(worker) failed: %v", err)
	}
	if workerBP.Type != dataobj.TypeWorkerPayload ||
		workerBP.Image != "python:3.12" ||
		workerBP.RuntimeQallVersion != "0.4.2" ||
		!slices.Equal(workerBP.Requirements, []string{"qiskit"}) {
		t.Fatalf("unexpected worker Payload: %+v", workerBP)
	}

	// Reject payloads passed directly without parent nodes, mismatched types, and missing payload_hash.
	for name, fn := range map[string]func() error{
		"task payload without node":   func() error { _, err := ws.GetTaskPayload(ctx, tp.Hash); return err },
		"worker node as task":         func() error { _, err := ws.GetTaskPayload(ctx, wn.Hash); return err },
		"worker payload without node": func() error { _, err := ws.GetWorkerPayload(ctx, wp.Hash); return err },
		"task node as worker":         func() error { _, err := ws.GetWorkerPayload(ctx, tn.Hash); return err },
		"build from raw payload":      func() error { _, err := ws.GetPayload(ctx, tp.Hash); return err },
		"task node empty payload":     func() error { _, err := ws.GetTaskPayload(ctx, emptyNode.Hash); return err },
	} {
		if err := fn(); err == nil {
			t.Errorf("expected error for case %q", name)
		}
	}
}

func TestWorkspace_VerifyRemoteBlockIntegrity(t *testing.T) {
	localDir := t.TempDir()
	validPayload := mustTaskPayloadBlock(t, "return 'ok'")

	sha512CID, err := (cid.Prefix{
		Version:  1,
		Codec:    cid.Raw,
		MhType:   mh.SHA2_512,
		MhLength: -1,
	}).Sum([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}

	sum := sha256.Sum256([]byte("hello"))
	truncMH, err := mh.Encode(sum[:16], mh.SHA2_256)
	if err != nil {
		t.Fatal(err)
	}
	truncCID := cid.NewCidV1(cid.Raw, truncMH).String()

	reg := newStubBlockRegistry(map[string][]byte{
		validPayload.Hash:  []byte("TAMPERED_BYTES"),
		"not-a-valid-cid":  []byte("ignored"),
		sha512CID.String(): []byte("hello"),
		truncCID:           []byte("hello"),
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Corrupted bytes returned for a valid CID -> rejected and never persisted.
	_, err = ws.GetBlock(context.Background(), validPayload.Hash)
	if !errors.Is(err, blockstore.ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation for corrupted payload, got %v", err)
	}
	if _, statErr := os.Stat(localBlockPath(localDir, validPayload.Hash)); !os.IsNotExist(statErr) {
		t.Fatal("corrupted block must not be persisted in LocalDir")
	}

	// 2. Invalid CID, non-SHA2-256 algorithm, and truncated digest -> rejected before network call.
	for _, badHash := range []string{"not-a-valid-cid", sha512CID.String(), truncCID} {
		var fetchNotified bool
		_, err = ws.Fetch(context.Background(), []string{badHash}, func(string) {
			fetchNotified = true
		})
		if !errors.Is(err, blockstore.ErrIntegrityViolation) {
			t.Fatalf("expected ErrIntegrityViolation for %q, got %v", badHash, err)
		}
		if fetchNotified {
			t.Fatalf("onFetch must not fire for rejected CID %q", badHash)
		}
		if got := reg.fetchCount(badHash); got != 0 {
			t.Fatalf("expected 0 registry calls for rejected CID %q, got %d", badHash, got)
		}
	}
}

func TestWorkspace_CustomBlockRelPath(t *testing.T) {
	blk := mustRawBlock(t, []byte("hello"))
	reg := newStubBlockRegistry(map[string][]byte{
		blk.Hash: blk.Data,
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: t.TempDir(),
		Remote:   reg,
		BlockRelPath: func(hash string) string {
			return filepath.Join("objects", hash[:2], hash)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := ws.GetBlock(context.Background(), blk.Hash)
	if err != nil || string(got) != "hello" {
		t.Fatalf("unexpected GetBlock result: %q (err=%v)", string(got), err)
	}

	onDisk, err := os.ReadFile(filepath.Join(ws.LocalDir(), "objects", blk.Hash[:2], blk.Hash))
	if err != nil || string(onDisk) != "hello" {
		t.Fatalf("expected block at custom rel path, got %q (err=%v)", string(onDisk), err)
	}
}
