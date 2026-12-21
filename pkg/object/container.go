package object

import "time"

type ContainerEngine string

const (
	EngineDocker ContainerEngine = "docker"
	EngineGVisor ContainerEngine = "gvisor"
)

type ImagePullPolicy string

const (
	PullIfNotPresent ImagePullPolicy = "if_not_present"
	PullAlways       ImagePullPolicy = "always"
	PullNever        ImagePullPolicy = "never"
)

type RuntimeStatus string

const (
	StatusPending RuntimeStatus = "PENDING"
	StatusRunning RuntimeStatus = "RUNNING"
	StatusDone    RuntimeStatus = "DONE"
	StatusError   RuntimeStatus = "ERROR"
	StatusUnknown RuntimeStatus = "UNKNOWN"
)

type ImageRegistryAuth struct {
	ServerAddress string
	Username      string
	Password      string
}

type ContainerResourceLimits struct {
	NanoCPUs     int64
	MemoryBytes  int64
	GPUCount     int
	GPUDeviceIDs []string
}

const (
	LabelManagedKey     = "qall.managed"
	LabelManagedValue   = "true"
	LabelRoleKey        = "qall.role"
	LabelWorkflowRunKey = "qall.workflow_run_id"
	LabelRunIDKey       = "qall.run_id"

	RoleTask   = "task"
	RoleWorker = "worker"
)

type ContainerHandle struct {
	ContainerID string
	Address     string // Populated for workers ("<container_name>:<port>")
}

type ContainerState struct {
	Status     RuntimeStatus
	ExitCode   int32
	OOMKilled  bool
	Error      string
	StartedAt  time.Time
	FinishedAt time.Time
}

type ClearTaskRequest struct {
	ContainerID  string
	TaskRunID    string
	TaskHash     string
	ArtifactHash string
	EvictBlocks  bool
	RemoveImage  string // Optional image tag to remove if no longer in use
}

type ClearWorkerRequest struct {
	ContainerID string
	WorkerRunID string
	WorkerHash  string
	EvictBlocks bool
	RemoveImage string
}
