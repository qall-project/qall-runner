package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"golang.org/x/sync/errgroup"

	"github.com/qall-project/qall-runner/pkg/blockstore"
	"github.com/qall-project/qall-runner/pkg/container"
	"github.com/qall-project/qall-runner/pkg/object"
)

type Config struct {
	DefaultRegistryAuth *object.ImageRegistryAuth
	DefaultPullPolicy   object.ImagePullPolicy
	OnPullingImage      func(ctx context.Context, image string)
	OnPullingBlocks     func(ctx context.Context, rootHash string)
}

type Core struct {
	backend   container.ContainerBackend
	workspace blockstore.BlockWorkspace // Optional when callers always supply HostBlockRegistryDir
	cfg       Config
	logger    *slog.Logger
}

func NewCore(
	backend container.ContainerBackend,
	workspace blockstore.BlockWorkspace,
	cfg Config,
	logger *slog.Logger,
) (*Core, error) {
	if backend == nil {
		return nil, fmt.Errorf("Core: container backend is required")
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

// PrepareTask pulls the task image and downloads its block tree (task + optional input artifact)
// into the local cache without starting any container.
func (r *Core) PrepareTask(ctx context.Context, req object.PrepareTaskRequest) error {
	if strings.TrimSpace(req.Image) == "" {
		return fmt.Errorf("prepare task: image is required")
	}

	if strings.TrimSpace(req.TaskHash) == "" {
		return fmt.Errorf("prepare task: task_hash is required")
	}

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return r.ensureImage(gCtx, req.Image, req.PullPolicy, req.RegistryAuth)
	})

	if r.workspace != nil {
		g.Go(func() error {
			return r.workspace.Stage(gCtx, []string{req.TaskHash, req.ArtifactHash}, func(rootHash string) {
				if r.cfg.OnPullingBlocks != nil {
					r.cfg.OnPullingBlocks(gCtx, rootHash)
				}
			})
		})
	}

	return g.Wait()
}

// PrepareWorker pulls the worker image and downloads its block tree without starting any container.
func (r *Core) PrepareWorker(ctx context.Context, req object.PrepareWorkerRequest) error {
	if strings.TrimSpace(req.Image) == "" {
		return fmt.Errorf("prepare worker: image is required")
	}

	if strings.TrimSpace(req.WorkerHash) == "" {
		return fmt.Errorf("prepare worker: worker_hash is required")
	}

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return r.ensureImage(gCtx, req.Image, req.PullPolicy, req.RegistryAuth)
	})

	if r.workspace != nil {
		g.Go(func() error {
			return r.workspace.Stage(gCtx, []string{req.WorkerHash}, func(rootHash string) {
				if r.cfg.OnPullingBlocks != nil {
					r.cfg.OnPullingBlocks(gCtx, rootHash)
				}
			})
		})
	}

	return g.Wait()
}

// StartTask ensures all required artifacts (image + blocks) are ready locally, then starts the task container.
func (r *Core) StartTask(ctx context.Context, req object.StartTaskRequest) (object.ContainerHandle, error) {
	if req.TaskRunID == "" || req.WorkflowRunID == "" || req.TaskHash == "" || req.Image == "" {
		return object.ContainerHandle{}, fmt.Errorf("start task: workflow_run_id, task_run_id, task_hash, and image are required")
	}

	if err := r.ensureImage(ctx, req.Image, req.PullPolicy, req.RegistryAuth); err != nil {
		return object.ContainerHandle{}, err
	}

	hostRegistryDir, leased, err := r.resolveRegistryDir(ctx, req.TaskRunID, req.HostBlockRegistryDir, req.TaskHash, req.ArtifactHash)

	if err != nil {
		return object.ContainerHandle{}, err
	}

	handle, err := r.backend.StartTaskContainer(ctx, req, hostRegistryDir)

	if err != nil {
		if leased {
			_ = r.workspace.ReleaseRun(req.TaskRunID)
		}

		return object.ContainerHandle{}, err
	}

	return handle, nil
}

// StartWorker ensures the worker image and blocks are ready locally, then starts the worker container.
func (r *Core) StartWorker(ctx context.Context, req object.StartWorkerRequest) (object.ContainerHandle, error) {
	if req.WorkerRunID == "" || req.WorkerHash == "" || req.Image == "" {
		return object.ContainerHandle{}, fmt.Errorf("start worker: worker_run_id, worker_hash, and image are required")
	}

	if err := r.ensureImage(ctx, req.Image, req.PullPolicy, req.RegistryAuth); err != nil {
		return object.ContainerHandle{}, err
	}

	hostRegistryDir, leased, err := r.resolveRegistryDir(ctx, req.WorkerRunID, req.HostBlockRegistryDir, req.WorkerHash)

	if err != nil {
		return object.ContainerHandle{}, err
	}

	handle, err := r.backend.StartWorkerContainer(ctx, req, hostRegistryDir)

	if err != nil {
		if leased {
			_ = r.workspace.ReleaseRun(req.WorkerRunID)
		}

		return object.ContainerHandle{}, err
	}

	return handle, nil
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

// ClearTask removes the task container, secret token, dataloader volumes, per-task /registry mount,
// and (when EvictBlocks is set) any unleased cached blocks for TaskHash and ArtifactHash.
func (r *Core) ClearTask(ctx context.Context, req object.ClearTaskRequest) error {
	var errs []error

	if err := r.backend.RemoveContainer(ctx, req.ContainerID, req.TaskRunID); err != nil {
		errs = append(errs, err)
	}

	if req.TaskRunID != "" {
		if err := r.backend.ReapTaskVolumes(ctx, req.TaskRunID); err != nil {
			errs = append(errs, err)
		}

		if r.workspace != nil {
			if err := r.workspace.ReleaseRun(req.TaskRunID); err != nil {
				errs = append(errs, err)
			}
		}
	}

	if req.EvictBlocks && r.workspace != nil {
		if err := r.workspace.EvictRoots([]string{req.TaskHash, req.ArtifactHash}); err != nil {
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

// ClearWorker removes the worker container, secret token, per-worker /registry mount, and unleased cached blocks.
func (r *Core) ClearWorker(ctx context.Context, req object.ClearWorkerRequest) error {
	var errs []error

	if err := r.backend.RemoveContainer(ctx, req.ContainerID, req.WorkerRunID); err != nil {
		errs = append(errs, err)
	}

	if req.WorkerRunID != "" && r.workspace != nil {
		if err := r.workspace.ReleaseRun(req.WorkerRunID); err != nil {
			errs = append(errs, err)
		}
	}

	if req.EvictBlocks && r.workspace != nil {
		if err := r.workspace.EvictRoots([]string{req.WorkerHash}); err != nil {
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

// ClearWorkflowRun reaps any run-scoped dataloader volumes and deletes the shared /workdir sandbox directory.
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

func (r *Core) resolveRegistryDir(
	ctx context.Context,
	runID, explicitHostDir string,
	rootHashes ...string,
) (string, bool, error) {
	if trimmed := strings.TrimSpace(explicitHostDir); trimmed != "" {
		return trimmed, false, nil
	}

	if r.workspace == nil {
		return "", false, fmt.Errorf("no block workspace configured and HostBlockRegistryDir is empty")
	}

	dir, err := r.workspace.Materialize(ctx, runID, rootHashes, func(rootHash string) {
		if r.cfg.OnPullingBlocks != nil {
			r.cfg.OnPullingBlocks(ctx, rootHash)
		}
	})

	if err != nil {
		return "", false, err
	}

	return dir, true, nil
}
