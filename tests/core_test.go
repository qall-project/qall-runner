package tests

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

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

	c, err := core.NewCore(&stubContainerBackend{}, nil, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := c.PrepareTask(context.Background(), object.PrepareTaskRequest{TaskHash: "h1"}); err == nil {
		t.Fatal("expected error when PrepareTask image is empty")
	}

	if err := c.PrepareTask(context.Background(), object.PrepareTaskRequest{Image: "img:1"}); err == nil {
		t.Fatal("expected error when PrepareTask task_hash is empty")
	}

	if err := c.PrepareWorker(context.Background(), object.PrepareWorkerRequest{WorkerHash: "w1"}); err == nil {
		t.Fatal("expected error when PrepareWorker image is empty")
	}

	if _, err := c.StartTask(context.Background(), object.StartTaskRequest{TaskRunID: "tr-1"}); err == nil {
		t.Fatal("expected error when StartTask required fields are missing")
	}

	if _, err := c.StartWorker(context.Background(), object.StartWorkerRequest{WorkerRunID: "wr-1"}); err == nil {
		t.Fatal("expected error when StartWorker required fields are missing")
	}
}

func TestCore_PrepareAndHooks(t *testing.T) {
	reg := newStubBlockRegistry(map[string][]byte{
		"task_hash":   []byte(`{"type":"task"}`),
		"art_hash":    []byte(`{"x":1}`),
		"worker_hash": []byte(`{"type":"worker"}`),
	})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	defaultAuth := &object.ImageRegistryAuth{ServerAddress: "rg.local", Username: "u", Password: "p"}
	be := &stubContainerBackend{triggerOnPull: true}

	var mu sync.Mutex
	var pulledImages, pulledBlocks []string

	c, err := core.NewCore(be, ws, core.Config{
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

	err = c.PrepareTask(context.Background(), object.PrepareTaskRequest{
		Image:        "rg.local/task:v1",
		TaskHash:     "task_hash",
		ArtifactHash: "art_hash",
	})

	if err != nil {
		t.Fatalf("PrepareTask failed: %v", err)
	}

	if len(be.pullCalls) != 1 || be.pullCalls[0].policy != object.PullAlways || be.pullCalls[0].auth != defaultAuth {
		t.Fatalf("expected default policy/auth applied, got %+v", be.pullCalls)
	}

	if len(pulledImages) != 1 || pulledImages[0] != "rg.local/task:v1" {
		t.Fatalf("unexpected OnPullingImage hook calls: %v", pulledImages)
	}

	if len(pulledBlocks) != 2 {
		t.Fatalf("expected 2 OnPullingBlocks calls (task + artifact), got %v", pulledBlocks)
	}

	err = c.PrepareWorker(context.Background(), object.PrepareWorkerRequest{
		Image:      "rg.local/worker:v1",
		PullPolicy: object.PullNever,
		WorkerHash: "worker_hash",
	})

	if err != nil {
		t.Fatalf("PrepareWorker failed: %v", err)
	}

	if be.pullCalls[1].policy != object.PullNever {
		t.Fatalf("expected request PullPolicy override, got %q", be.pullCalls[1].policy)
	}
}

func TestCore_StartTaskAndClearLifecycle(t *testing.T) {
	stateDir := t.TempDir()
	reg := newStubBlockRegistry(map[string][]byte{
		"task_h": []byte(`{"type":"task"}`),
		"art_h":  []byte(`{"input":42}`),
	})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: stateDir})
	if err != nil {
		t.Fatal(err)
	}

	be := &stubContainerBackend{
		stateToReturn: object.ContainerState{Status: object.StatusDone, ExitCode: 0},
		logsToReturn:  "task completed\n",
	}

	c, err := core.NewCore(be, ws, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	handle, err := c.StartTask(context.Background(), object.StartTaskRequest{
		Image:         "rg.local/task:v1",
		WorkflowRunID: "wf-1",
		TaskRunID:     "tr-1",
		TaskHash:      "task_h",
		ArtifactHash:  "art_h",
	})

	if err != nil {
		t.Fatalf("StartTask failed: %v", err)
	}

	if handle.ContainerID != "cid-task-tr-1" {
		t.Fatalf("unexpected container handle: %+v", handle)
	}

	// Verify materialized /registry directory was passed to the backend.
	if _, err := os.Stat(filepath.Join(be.lastRegistryDir, blockstore.DefaultBlockRelPath("task_h"))); err != nil {
		t.Fatalf("expected task block materialized in %s: %v", be.lastRegistryDir, err)
	}

	st, err := c.Wait(context.Background(), handle.ContainerID)
	if err != nil || st.Status != object.StatusDone {
		t.Fatalf("unexpected wait result: state=%+v err=%v", st, err)
	}

	logs, err := c.TailLogs(context.Background(), handle.ContainerID, 50)
	if err != nil || logs != "task completed\n" {
		t.Fatalf("unexpected logs: %q err=%v", logs, err)
	}

	// ClearTask removes container, volumes, run workspace, cached blocks and image.
	err = c.ClearTask(context.Background(), object.ClearTaskRequest{
		ContainerID:  handle.ContainerID,
		TaskRunID:    "tr-1",
		TaskHash:     "task_h",
		ArtifactHash: "art_h",
		EvictBlocks:  true,
		RemoveImage:  "rg.local/task:v1",
	})

	if err != nil {
		t.Fatalf("ClearTask failed: %v", err)
	}

	if _, err := os.Stat(be.lastRegistryDir); !os.IsNotExist(err) {
		t.Fatalf("expected run registry dir to be removed after ClearTask")
	}

	if len(be.removedConts) != 1 || len(be.reapedTasks) != 1 || len(be.removedImages) != 1 {
		t.Fatalf("expected container, task volumes and image to be cleaned up")
	}

	if err := c.ClearWorkflowRun(context.Background(), "wf-1"); err != nil {
		t.Fatalf("ClearWorkflowRun failed: %v", err)
	}

	if len(be.reapedWorkflows) != 1 || len(be.removedSandbox) != 1 {
		t.Fatalf("expected workflow volumes and sandbox to be cleaned up")
	}
}

func TestCore_StartTaskRollbackOnBackendFailure(t *testing.T) {
	stateDir := t.TempDir()
	reg := newStubBlockRegistry(map[string][]byte{"task_h": []byte("code")})

	ws, err := blockstore.NewWorkspace(reg, blockstore.Config{StateDir: stateDir})
	if err != nil {
		t.Fatal(err)
	}

	be := &stubContainerBackend{startTaskErr: errors.New("docker start failed")}
	c, err := core.NewCore(be, ws, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.StartTask(context.Background(), object.StartTaskRequest{
		Image:         "rg.local/task:v1",
		WorkflowRunID: "wf-1",
		TaskRunID:     "tr-rollback",
		TaskHash:      "task_h",
	})

	if err == nil {
		t.Fatal("expected StartTask to fail")
	}

	// Materialized run dir must have been rolled back via ReleaseRun.
	if _, statErr := os.Stat(be.lastRegistryDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected run registry dir %s to be rolled back on start failure", be.lastRegistryDir)
	}
}

func TestCore_ExplicitHostRegistryDirWithoutWorkspace(t *testing.T) {
	be := &stubContainerBackend{}
	c, err := core.NewCore(be, nil, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Without workspace and without HostBlockRegistryDir -> error.
	_, err = c.StartWorker(context.Background(), object.StartWorkerRequest{
		Image:       "local-worker:v1",
		WorkerRunID: "wr-1",
		WorkerHash:  "wh-1",
	})
	if err == nil {
		t.Fatal("expected error when both workspace and HostBlockRegistryDir are missing")
	}

	// Explicit HostBlockRegistryDir works without a workspace (qall-daemon mode).
	handle, err := c.StartWorker(context.Background(), object.StartWorkerRequest{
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

	c, err := core.NewCore(be, nil, core.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}

	err = c.ClearTask(context.Background(), object.ClearTaskRequest{
		ContainerID: "cid-1",
		TaskRunID:   "tr-1",
		RemoveImage: "img:1",
	})

	if !errors.Is(err, errCont) || !errors.Is(err, errVol) || !errors.Is(err, errImg) {
		t.Fatalf("expected all cleanup errors to be joined, got: %v", err)
	}
}
