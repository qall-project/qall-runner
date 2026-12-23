package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"golang.org/x/sync/errgroup"

	dataobj "github.com/qall-project/qall-data/go/pkg/object"
	"github.com/qall-project/qall-runner/pkg/backend"
	"github.com/qall-project/qall-runner/pkg/blockstore"
	"github.com/qall-project/qall-runner/pkg/object"
)

type Config struct {
	DefaultRegistryAuth *object.ImageRegistryAuth
	DefaultPullPolicy   object.ImagePullPolicy
	OnPullingImage      func(ctx context.Context, image string)
	OnPullingBlocks     func(ctx context.Context, rootHash string)
}

type Core struct {
	backend   backend.ContainerBackend
	workspace blockstore.BlockWorkspace // Optional when callers manage HostBlockRegistryDir externally
	cfg       Config
	logger    *slog.Logger
}

func NewCore(
	backend backend.ContainerBackend,
	workspace blockstore.BlockWorkspace,
	cfg Config,
	logger *slog.Logger,
) (*Core, error) {
	if backend == nil {
		return nil, fmt.Errorf("runner: container backend is required")
	}

	if cfg.DefaultPullPolicy == "" {
		cfg.DefaultPullPolicy = object.PullIfNotPresent
	}

	if logger == nil {
		logger = slog.Default()
	}

	return &Core{
		backend:   backend,
		workspace: workspace,
		cfg:       cfg,
		logger:    logger,
	}, nil
}

// FetchTask ensures the full task DAG (and artifact when a remote registry is configured) exists locally.
func (r *Core) FetchTask(ctx context.Context, taskHash, artifactHash string) error {
	if r.workspace == nil {
		return nil
	}

	roots := []string{taskHash}
	if strings.TrimSpace(artifactHash) != "" && r.workspace.HasRemote() {
		roots = append(roots, artifactHash)
	}

	_, err := r.workspace.Fetch(ctx, roots, func(rootHash string) {
		if r.cfg.OnPullingBlocks != nil {
			r.cfg.OnPullingBlocks(ctx, rootHash)
		}
	})
	return err
}

// FetchWorker ensures the worker node and its payload exist locally.
func (r *Core) FetchWorker(ctx context.Context, workerHash string) error {
	if r.workspace == nil {
		return nil
	}

	_, err := r.workspace.Fetch(ctx, []string{workerHash}, func(rootHash string) {
		if r.cfg.OnPullingBlocks != nil {
			r.cfg.OnPullingBlocks(ctx, rootHash)
		}
	})
	return err
}

func (r *Core) GetTaskPayload(ctx context.Context, taskHash string) (dataobj.TaskPayload, error) {
	if r.workspace == nil {
		return dataobj.TaskPayload{}, fmt.Errorf("runner: no block workspace configured")
	}
	return r.workspace.GetTaskPayload(ctx, taskHash)
}

func (r *Core) GetWorkerPayload(ctx context.Context, workerHash string) (dataobj.WorkerPayload, error) {
	if r.workspace == nil {
		return dataobj.WorkerPayload{}, fmt.Errorf("runner: no block workspace configured")
	}
	return r.workspace.GetWorkerPayload(ctx, workerHash)
}

func (r *Core) GetPayload(ctx context.Context, hash string) (dataobj.Payload, error) {
	if r.workspace == nil {
		return dataobj.Payload{}, fmt.Errorf("runner: no block workspace configured")
	}
	return r.workspace.GetPayload(ctx, hash)
}

// PrepareTask pulls the task image and fetches its block tree locally without starting a container.
func (r *Core) PrepareTask(ctx context.Context, req object.PrepareTaskRequest) error {
	if strings.TrimSpace(req.Image) == "" || strings.TrimSpace(req.TaskHash) == "" {
		return fmt.Errorf("prepare task: image and task_hash are required")
	}

	g, gCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return r.ensureImage(gCtx, req.Image, req.PullPolicy, req.RegistryAuth)
	})
	g.Go(func() error {
		return r.FetchTask(gCtx, req.TaskHash, req.ArtifactHash)
	})
	return g.Wait()
}

// PrepareWorker pulls the worker image and fetches its block tree locally without starting a container.
func (r *Core) PrepareWorker(ctx context.Context, req object.PrepareWorkerRequest) error {
	if strings.TrimSpace(req.Image) == "" || strings.TrimSpace(req.WorkerHash) == "" {
		return fmt.Errorf("prepare worker: image and worker_hash are required")
	}

	g, gCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return r.ensureImage(gCtx, req.Image, req.PullPolicy, req.RegistryAuth)
	})
	g.Go(func() error {
		return r.FetchWorker(gCtx, req.WorkerHash)
	})
	return g.Wait()
}

// StartTask ensures the image and block tree are present locally, then starts the task container.
func (r *Core) StartTask(ctx context.Context, req object.StartTaskRequest) (object.ContainerHandle, error) {
	if req.TaskRunID == "" || req.WorkflowRunID == "" || req.TaskHash == "" || req.Image == "" {
		return object.ContainerHandle{}, fmt.Errorf("start task: workflow_run_id, task_run_id, task_hash, and image are required")
	}

	if err := r.ensureImage(ctx, req.Image, req.PullPolicy, req.RegistryAuth); err != nil {
		return object.ContainerHandle{}, err
	}

	if err := r.FetchTask(ctx, req.TaskHash, req.ArtifactHash); err != nil {
		return object.ContainerHandle{}, err
	}

	hostRegistryDir, err := r.resolveRegistryDir(req.HostBlockRegistryDir)
	if err != nil {
		return object.ContainerHandle{}, err
	}

	return r.backend.StartTaskContainer(ctx, req, hostRegistryDir)
}

// StartWorker ensures the image and worker blocks are present locally, then starts the worker container.
func (r *Core) StartWorker(ctx context.Context, req object.StartWorkerRequest) (object.ContainerHandle, error) {
	if req.WorkerRunID == "" || req.WorkerHash == "" || req.Image == "" {
		return object.ContainerHandle{}, fmt.Errorf("start worker: worker_run_id, worker_hash, and image are required")
	}

	if err := r.ensureImage(ctx, req.Image, req.PullPolicy, req.RegistryAuth); err != nil {
		return object.ContainerHandle{}, err
	}

	if err := r.FetchWorker(ctx, req.WorkerHash); err != nil {
		return object.ContainerHandle{}, err
	}

	hostRegistryDir, err := r.resolveRegistryDir(req.HostBlockRegistryDir)
	if err != nil {
		return object.ContainerHandle{}, err
	}

	return r.backend.StartWorkerContainer(ctx, req, hostRegistryDir)
}

func (r *Core) GetState(ctx context.Context, containerID string) (object.ContainerState, error) {
	return r.backend.InspectContainer(ctx, containerID)
}

func (r *Core) Wait(ctx context.Context, containerID string) (object.ContainerState, error) {
	return r.backend.WaitContainer(ctx, containerID)
}

func (r *Core) TailLogs(ctx context.Context, containerID string, tailLines int) (string, error) {
	return r.backend.TailLogs(ctx, containerID, tailLines)
}

func (r *Core) Stop(ctx context.Context, containerID string) error {
	return r.backend.StopContainer(ctx, containerID)
}

func (r *Core) StopAll(ctx context.Context) error {
	return r.backend.StopAllManaged(ctx)
}

func (r *Core) ClearTask(ctx context.Context, req object.ClearTaskRequest) error {
	var errs []error

	if err := r.backend.RemoveContainer(ctx, req.ContainerID, req.TaskRunID); err != nil {
		errs = append(errs, err)
	}
	if req.TaskRunID != "" {
		if err := r.backend.ReapTaskVolumes(ctx, req.TaskRunID); err != nil {
			errs = append(errs, err)
		}
	}
	if req.RemoveImage != "" {
		if err := r.backend.RemoveImage(ctx, req.RemoveImage); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (r *Core) ClearWorker(ctx context.Context, req object.ClearWorkerRequest) error {
	var errs []error

	if err := r.backend.RemoveContainer(ctx, req.ContainerID, req.WorkerRunID); err != nil {
		errs = append(errs, err)
	}
	if req.RemoveImage != "" {
		if err := r.backend.RemoveImage(ctx, req.RemoveImage); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (r *Core) ClearWorkflowRun(ctx context.Context, workflowRunID string) error {
	var errs []error

	if err := r.backend.ReapWorkflowRunVolumes(ctx, workflowRunID); err != nil {
		errs = append(errs, err)
	}
	if err := r.backend.RemoveWorkflowSandbox(workflowRunID); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

func (r *Core) ReapTaskVolumes(ctx context.Context, taskRunID string) error {
	return r.backend.ReapTaskVolumes(ctx, taskRunID)
}

func (r *Core) ReapWorkflowRunVolumes(ctx context.Context, workflowRunID string) error {
	return r.backend.ReapWorkflowRunVolumes(ctx, workflowRunID)
}

func (r *Core) RemoveWorkflowRunVolumes(ctx context.Context, workflowRunID string, names []string) error {
	return r.backend.RemoveWorkflowRunVolumes(ctx, workflowRunID, names)
}

func (r *Core) Close() error {
	return r.backend.Close()
}

func (r *Core) ensureImage(ctx context.Context, image string, policy object.ImagePullPolicy, auth *object.ImageRegistryAuth) error {
	if policy == "" {
		policy = r.cfg.DefaultPullPolicy
	}
	if auth == nil {
		auth = r.cfg.DefaultRegistryAuth
	}

	return r.backend.PullImage(ctx, image, policy, auth, func() {
		if r.cfg.OnPullingImage != nil {
			r.cfg.OnPullingImage(ctx, image)
		}
	})
}

func (r *Core) resolveRegistryDir(explicitHostDir string) (string, error) {
	if trimmed := strings.TrimSpace(explicitHostDir); trimmed != "" {
		return trimmed, nil
	}
	if r.workspace == nil {
		return "", fmt.Errorf("no block workspace configured and HostBlockRegistryDir is empty")
	}
	return r.workspace.LocalDir(), nil
}
