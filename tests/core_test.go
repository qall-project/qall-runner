package tests

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"testing"

	dataobj "github.com/qall-project/qall-data/go/pkg/object"
	"github.com/qall-project/qall-runner/pkg/backend"
	"github.com/qall-project/qall-runner/pkg/blockstore"
	"github.com/qall-project/qall-runner/pkg/core"
	"github.com/qall-project/qall-runner/pkg/object"
)

var _ backend.ContainerBackend = (*stubContainerBackend)(nil)

type pullCall struct {
	image  string
	policy object.ImagePullPolicy
	auth   *object.ImageRegistryAuth
}

type stubContainerBackend struct {
	mu sync.Mutex

	pullErr         error
	triggerOnPull   bool
	pullCalls       []pullCall
	startTaskErr    error
	startWorkerErr  error
	lastRegistryDir string
	removedConts    []string
	removedImages   []string
	reapedTasks     []string
	reapedWorkflows []string
	removedSandbox  []string
	stoppedIDs      []string
	stopAllCalled   bool
	closed          bool

	removeContainerErr error
	reapTaskErr        error
	removeImageErr     error
	stateToReturn      object.ContainerState
	logsToReturn       string
}

func (s *stubContainerBackend) PullImage(_ context.Context, image string, policy object.ImagePullPolicy, auth *object.ImageRegistryAuth, onPull func()) error {
	s.mu.Lock()
	s.pullCalls = append(s.pullCalls, pullCall{image: image, policy: policy, auth: auth})
	trigger := s.triggerOnPull
	err := s.pullErr
	s.mu.Unlock()

	if trigger && onPull != nil {
		onPull()
	}

	return err
}

func (s *stubContainerBackend) RemoveImage(_ context.Context, image string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removedImages = append(s.removedImages, image)
	return s.removeImageErr
}

func (s *stubContainerBackend) StartTaskContainer(_ context.Context, req object.StartTaskRequest, hostRegistryDir string) (object.ContainerHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRegistryDir = hostRegistryDir

	if s.startTaskErr != nil {
		return object.ContainerHandle{}, s.startTaskErr
	}

	return object.ContainerHandle{ContainerID: "cid-task-" + req.TaskRunID}, nil
}

func (s *stubContainerBackend) StartWorkerContainer(_ context.Context, req object.StartWorkerRequest, hostRegistryDir string) (object.ContainerHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRegistryDir = hostRegistryDir

	if s.startWorkerErr != nil {
		return object.ContainerHandle{}, s.startWorkerErr
	}

	return object.ContainerHandle{
		ContainerID: "cid-worker-" + req.WorkerRunID,
		Address:     "qall-worker-" + req.WorkerRunID + ":50055",
	}, nil
}

func (s *stubContainerBackend) InspectContainer(_ context.Context, _ string) (object.ContainerState, error) {
	return s.stateToReturn, nil
}

func (s *stubContainerBackend) WaitContainer(_ context.Context, _ string) (object.ContainerState, error) {
	return s.stateToReturn, nil
}

func (s *stubContainerBackend) TailLogs(_ context.Context, _ string, _ int) (string, error) {
	return s.logsToReturn, nil
}

func (s *stubContainerBackend) StopContainer(_ context.Context, containerID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stoppedIDs = append(s.stoppedIDs, containerID)
	return nil
}

func (s *stubContainerBackend) RemoveContainer(_ context.Context, containerID, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removedConts = append(s.removedConts, containerID)
	return s.removeContainerErr
}

func (s *stubContainerBackend) StopAllManaged(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopAllCalled = true
	return nil
}

func (s *stubContainerBackend) ReapTaskVolumes(_ context.Context, taskRunID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reapedTasks = append(s.reapedTasks, taskRunID)
	return s.reapTaskErr
}

func (s *stubContainerBackend) ReapWorkflowRunVolumes(_ context.Context, workflowRunID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reapedWorkflows = append(s.reapedWorkflows, workflowRunID)
	return nil
}

func (s *stubContainerBackend) RemoveWorkflowRunVolumes(_ context.Context, _ string, _ []string) error {
	return nil
}

func (s *stubContainerBackend) RemoveWorkflowSandbox(workflowRunID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removedSandbox = append(s.removedSandbox, workflowRunID)
	return nil
}

func (s *stubContainerBackend) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func TestCore_ValidationErrors(t *testing.T) {
	if _, err := core.NewCore(nil, nil, core.Config{}, nil); err == nil {
		t.Fatal("expected error when backend is nil")
	}

	r, err := core.NewCore(&stubContainerBackend{}, nil, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := r.PrepareTask(context.Background(), object.PrepareTaskRequest{TaskHash: "h1"}); err == nil {
		t.Fatal("expected error when PrepareTask image is empty")
	}

	if err := r.PrepareTask(context.Background(), object.PrepareTaskRequest{Image: "img:1"}); err == nil {
		t.Fatal("expected error when PrepareTask task_hash is empty")
	}

	if err := r.PrepareWorker(context.Background(), object.PrepareWorkerRequest{WorkerHash: "w1"}); err == nil {
		t.Fatal("expected error when PrepareWorker image is empty")
	}

	if err := r.PrepareWorker(context.Background(), object.PrepareWorkerRequest{Image: "img:1"}); err == nil {
		t.Fatal("expected error when PrepareWorker worker_hash is empty")
	}

	if _, err := r.StartTask(context.Background(), object.StartTaskRequest{TaskRunID: "tr-1"}); err == nil {
		t.Fatal("expected error when StartTask required fields are missing")
	}

	if _, err := r.StartWorker(context.Background(), object.StartWorkerRequest{WorkerRunID: "wr-1"}); err == nil {
		t.Fatal("expected error when StartWorker required fields are missing")
	}
}

func TestCore_PrepareAndHooks(t *testing.T) {
	localDir := t.TempDir()
	taskPayload := mustTaskPayloadBlock(t, "run()")
	taskNode := mustTaskNodeBlock(t, taskPayload.Hash, nil)
	artifact := mustRawBlock(t, []byte(`{"x":1}`))
	workerPayload := mustWorkerPayloadBlock(t, "serve()")
	workerNode := mustWorkerNodeBlock(t, workerPayload.Hash)

	reg := newStubBlockRegistry(map[string][]byte{
		taskNode.Hash:      taskNode.Data,
		taskPayload.Hash:   taskPayload.Data,
		artifact.Hash:      artifact.Data,
		workerNode.Hash:    workerNode.Data,
		workerPayload.Hash: workerPayload.Data,
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	defaultAuth := &object.ImageRegistryAuth{ServerAddress: "rg.local", Username: "u", Password: "p"}
	be := &stubContainerBackend{triggerOnPull: true}

	var mu sync.Mutex
	var pulledImages, pulledBlocks []string

	r, err := core.NewCore(be, ws, core.Config{
		DefaultRegistryAuth: defaultAuth,
		DefaultPullPolicy:   object.PullAlways,
		OnPullingImage: func(_ context.Context, image string) {
			mu.Lock()
			pulledImages = append(pulledImages, image)
			mu.Unlock()
		},
		OnPullingBlocks: func(_ context.Context, rootHash string) {
			mu.Lock()
			pulledBlocks = append(pulledBlocks, rootHash)
			mu.Unlock()
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	err = r.PrepareTask(context.Background(), object.PrepareTaskRequest{
		Image:        "rg.local/task:v1",
		TaskHash:     taskNode.Hash,
		ArtifactHash: artifact.Hash,
	})
	if err != nil {
		t.Fatalf("PrepareTask failed: %v", err)
	}

	if len(be.pullCalls) != 1 || be.pullCalls[0].policy != object.PullAlways || be.pullCalls[0].auth != defaultAuth {
		t.Fatalf("expected default policy/auth applied, got %+v", be.pullCalls)
	}

	if !slices.Equal(pulledImages, []string{"rg.local/task:v1"}) {
		t.Fatalf("unexpected OnPullingImage hook calls: %v", pulledImages)
	}

	if !slices.Equal(pulledBlocks, []string{taskNode.Hash, artifact.Hash}) {
		t.Fatalf("expected OnPullingBlocks for task and artifact, got %v", pulledBlocks)
	}

	if _, err := os.Stat(localBlockPath(localDir, taskPayload.Hash)); err != nil {
		t.Fatalf("expected task payload fetched recursively into %s: %v", localDir, err)
	}

	err = r.PrepareWorker(context.Background(), object.PrepareWorkerRequest{
		Image:      "rg.local/worker:v1",
		PullPolicy: object.PullNever,
		WorkerHash: workerNode.Hash,
	})
	if err != nil {
		t.Fatalf("PrepareWorker failed: %v", err)
	}

	if be.pullCalls[1].policy != object.PullNever {
		t.Fatalf("expected request PullPolicy override, got %q", be.pullCalls[1].policy)
	}

	if _, err := os.Stat(localBlockPath(localDir, workerPayload.Hash)); err != nil {
		t.Fatalf("expected worker payload fetched recursively into %s: %v", localDir, err)
	}

	if !slices.Equal(pulledBlocks, []string{taskNode.Hash, artifact.Hash, workerNode.Hash}) {
		t.Fatalf("unexpected OnPullingBlocks sequence: %v", pulledBlocks)
	}
}

func TestCore_LocalOnlySkipsArtifactFetchAndExposesPayloads(t *testing.T) {
	localDir := t.TempDir()
	tp := mustTaskPayloadBlock(t, "local_task()")
	tn := mustTaskNodeBlock(t, tp.Hash, nil)
	wp := mustWorkerPayloadBlock(t, "local_worker()")
	wn := mustWorkerNodeBlock(t, wp.Hash)
	separateArtifact := mustRawBlock(t, []byte("stored-in-artifact-dir"))

	mustWriteLocalFile(t, localDir, tp.Hash, tp.Data)
	mustWriteLocalFile(t, localDir, tn.Hash, tn.Data)
	mustWriteLocalFile(t, localDir, wp.Hash, wp.Data)
	mustWriteLocalFile(t, localDir, wn.Hash, wn.Data)

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	r, err := core.NewCore(&stubContainerBackend{}, ws, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// In local-only mode (HasRemote == false), missing ArtifactHash must be skipped.
	err = r.PrepareTask(context.Background(), object.PrepareTaskRequest{
		Image:        "local/task:v1",
		TaskHash:     tn.Hash,
		ArtifactHash: separateArtifact.Hash,
	})
	if err != nil {
		t.Fatalf("PrepareTask in local-only mode failed: %v", err)
	}

	gotTP, err := r.GetTaskPayload(context.Background(), tn.Hash)
	if err != nil || gotTP.Code != "local_task()" {
		t.Fatalf("unexpected GetTaskPayload result: %+v err=%v", gotTP, err)
	}

	gotWP, err := r.GetWorkerPayload(context.Background(), wn.Hash)
	if err != nil || gotWP.Code != "local_worker()" {
		t.Fatalf("unexpected GetWorkerPayload result: %+v err=%v", gotWP, err)
	}

	gotBP, err := r.GetPayload(context.Background(), tn.Hash)
	if err != nil || gotBP.Type != dataobj.TypeTaskPayload {
		t.Fatalf("unexpected GetPayload result: %+v err=%v", gotBP, err)
	}

	// Without a workspace, payload helpers fail cleanly.
	rNoWS, err := core.NewCore(&stubContainerBackend{}, nil, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := rNoWS.GetTaskPayload(context.Background(), tn.Hash); err == nil {
		t.Fatal("expected GetTaskPayload to fail without workspace")
	}
	if _, err := rNoWS.GetWorkerPayload(context.Background(), wn.Hash); err == nil {
		t.Fatal("expected GetWorkerPayload to fail without workspace")
	}
	if _, err := rNoWS.GetPayload(context.Background(), tn.Hash); err == nil {
		t.Fatal("expected GetPayload to fail without workspace")
	}
}

func TestCore_StartTaskAndClearLifecycle(t *testing.T) {
	localDir := t.TempDir()
	tp := mustTaskPayloadBlock(t, "return 1")
	tn := mustTaskNodeBlock(t, tp.Hash, nil)
	artifact := mustRawBlock(t, []byte(`{"input":42}`))

	reg := newStubBlockRegistry(map[string][]byte{
		tn.Hash:       tn.Data,
		tp.Hash:       tp.Data,
		artifact.Hash: artifact.Data,
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	be := &stubContainerBackend{
		stateToReturn: object.ContainerState{Status: object.StatusDone, ExitCode: 0},
		logsToReturn:  "task completed\n",
	}

	r, err := core.NewCore(be, ws, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	handle, err := r.StartTask(context.Background(), object.StartTaskRequest{
		Image:         "rg.local/task:v1",
		WorkflowRunID: "wf-1",
		TaskRunID:     "tr-1",
		TaskHash:      tn.Hash,
		ArtifactHash:  artifact.Hash,
	})
	if err != nil {
		t.Fatalf("StartTask failed: %v", err)
	}

	if handle.ContainerID != "cid-task-tr-1" {
		t.Fatalf("unexpected container handle: %+v", handle)
	}

	// Backend receives the shared LocalDir directly, with all blocks already fetched.
	if be.lastRegistryDir != localDir {
		t.Fatalf("expected backend registry dir %q, got %q", localDir, be.lastRegistryDir)
	}

	for _, h := range []string{tn.Hash, tp.Hash, artifact.Hash} {
		if _, err := os.Stat(localBlockPath(localDir, h)); err != nil {
			t.Fatalf("expected block %s cached in %s: %v", h, localDir, err)
		}
	}

	st, err := r.Wait(context.Background(), handle.ContainerID)
	if err != nil || st.Status != object.StatusDone {
		t.Fatalf("unexpected wait result: state=%+v err=%v", st, err)
	}

	logs, err := r.TailLogs(context.Background(), handle.ContainerID, 50)
	if err != nil || logs != "task completed\n" {
		t.Fatalf("unexpected logs: %q err=%v", logs, err)
	}

	// ClearTask removes container, volumes and image, while leaving the stateless block cache intact.
	err = r.ClearTask(context.Background(), object.ClearTaskRequest{
		ContainerID: handle.ContainerID,
		TaskRunID:   "tr-1",
		RemoveImage: "rg.local/task:v1",
	})
	if err != nil {
		t.Fatalf("ClearTask failed: %v", err)
	}

	if _, err := os.Stat(localBlockPath(localDir, tn.Hash)); err != nil {
		t.Fatalf("expected cached block to remain in stateless LocalDir after ClearTask: %v", err)
	}

	if len(be.removedConts) != 1 || len(be.reapedTasks) != 1 || len(be.removedImages) != 1 {
		t.Fatalf("expected container, task volumes and image to be cleaned up")
	}

	if err := r.ClearWorkflowRun(context.Background(), "wf-1"); err != nil {
		t.Fatalf("ClearWorkflowRun failed: %v", err)
	}

	if len(be.reapedWorkflows) != 1 || len(be.removedSandbox) != 1 {
		t.Fatalf("expected workflow volumes and sandbox to be cleaned up")
	}

	err = r.ClearWorker(context.Background(), object.ClearWorkerRequest{
		ContainerID: "cid-worker-wr-1",
		WorkerRunID: "wr-1",
		RemoveImage: "rg.local/worker:v1",
	})
	if err != nil {
		t.Fatalf("ClearWorker failed: %v", err)
	}

	if len(be.removedConts) != 2 || len(be.removedImages) != 2 {
		t.Fatalf("expected worker container and image to be cleaned up")
	}
}

func TestCore_StartTaskBackendAndFetchErrors(t *testing.T) {
	localDir := t.TempDir()
	tp := mustTaskPayloadBlock(t, "return 1")
	tn := mustTaskNodeBlock(t, tp.Hash, nil)
	missingNode := mustTaskNodeBlock(t, mustTaskPayloadBlock(t, "missing").Hash, nil)

	reg := newStubBlockRegistry(map[string][]byte{
		tn.Hash: tn.Data,
		tp.Hash: tp.Data,
	})

	ws, err := blockstore.NewWorkspace(blockstore.Config{
		LocalDir: localDir,
		Remote:   reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	be := &stubContainerBackend{startTaskErr: errors.New("docker start failed")}
	r, err := core.NewCore(be, ws, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Missing block fails before StartTaskContainer is invoked.
	_, err = r.StartTask(context.Background(), object.StartTaskRequest{
		Image:         "rg.local/task:v1",
		WorkflowRunID: "wf-1",
		TaskRunID:     "tr-missing",
		TaskHash:      missingNode.Hash,
	})
	if err == nil {
		t.Fatal("expected StartTask to fail when block is missing")
	}
	if be.lastRegistryDir != "" {
		t.Fatalf("expected backend not to be called when fetch fails, got dir %q", be.lastRegistryDir)
	}

	// Backend failure surfaces cleanly while fetched blocks remain cached in LocalDir.
	_, err = r.StartTask(context.Background(), object.StartTaskRequest{
		Image:         "rg.local/task:v1",
		WorkflowRunID: "wf-1",
		TaskRunID:     "tr-fail",
		TaskHash:      tn.Hash,
	})
	if err == nil {
		t.Fatal("expected StartTask to fail on backend error")
	}
	if _, statErr := os.Stat(localBlockPath(localDir, tn.Hash)); statErr != nil {
		t.Fatalf("expected fetched block to remain cached in stateless LocalDir: %v", statErr)
	}
}

func TestCore_ExplicitHostRegistryDirWithoutWorkspace(t *testing.T) {
	be := &stubContainerBackend{}
	r, err := core.NewCore(be, nil, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Without workspace and without HostBlockRegistryDir -> error.
	_, err = r.StartWorker(context.Background(), object.StartWorkerRequest{
		Image:       "local-worker:v1",
		WorkerRunID: "wr-1",
		WorkerHash:  "wh-1",
	})
	if err == nil {
		t.Fatal("expected error when both workspace and HostBlockRegistryDir are missing")
	}

	// Explicit HostBlockRegistryDir works without a workspace (qall-daemon mode).
	handle, err := r.StartWorker(context.Background(), object.StartWorkerRequest{
		Image:                "local-worker:v1",
		WorkerRunID:          "wr-1",
		WorkerHash:           "wh-1",
		HostBlockRegistryDir: "/host/qall/registry",
	})
	if err != nil {
		t.Fatalf("StartWorker failed: %v", err)
	}

	if be.lastRegistryDir != "/host/qall/registry" || handle.Address == "" {
		t.Fatalf("unexpected backend dir %q or handle %+v", be.lastRegistryDir, handle)
	}
}

func TestCore_ClearTaskAggregatesAllErrors(t *testing.T) {
	errCont := errors.New("remove container failed")
	errVol := errors.New("reap volume failed")
	errImg := errors.New("remove image failed")

	be := &stubContainerBackend{
		removeContainerErr: errCont,
		reapTaskErr:        errVol,
		removeImageErr:     errImg,
	}

	r, err := core.NewCore(be, nil, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	err = r.ClearTask(context.Background(), object.ClearTaskRequest{
		ContainerID: "cid-1",
		TaskRunID:   "tr-1",
		RemoveImage: "img:1",
	})

	if !errors.Is(err, errCont) || !errors.Is(err, errVol) || !errors.Is(err, errImg) {
		t.Fatalf("expected all cleanup errors to be joined, got: %v", err)
	}
}
