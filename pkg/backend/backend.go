package backend

import (
	"context"

	"github.com/qall-project/qall-runner/pkg/object"
)

// ContainerBackend abstracts container & image operations across Docker (runc) and gVisor (runsc).
type ContainerBackend interface {
	PullImage(ctx context.Context, image string, policy object.ImagePullPolicy, auth *object.ImageRegistryAuth, onPull func()) error
	RemoveImage(ctx context.Context, image string) error
	StartTaskContainer(ctx context.Context, req object.StartTaskRequest, hostRegistryDir string) (object.ContainerHandle, error)
	StartWorkerContainer(ctx context.Context, req object.StartWorkerRequest, hostRegistryDir string) (object.ContainerHandle, error)
	InspectContainer(ctx context.Context, containerID string) (object.ContainerState, error)
	WaitContainer(ctx context.Context, containerID string) (object.ContainerState, error)
	TailLogs(ctx context.Context, containerID string, tailLines int) (string, error)
	StopContainer(ctx context.Context, containerID string) error
	RemoveContainer(ctx context.Context, containerID, runID string) error
	StopAllManaged(ctx context.Context) error
	ReapTaskVolumes(ctx context.Context, taskRunID string) error
	ReapWorkflowRunVolumes(ctx context.Context, workflowRunID string) error
	RemoveWorkflowRunVolumes(ctx context.Context, workflowRunID string, names []string) error
	RemoveWorkflowSandbox(workflowRunID string) error
	Close() error
}
