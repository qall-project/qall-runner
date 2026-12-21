package object

type PrepareTaskRequest struct {
	Image        string
	PullPolicy   ImagePullPolicy
	RegistryAuth *ImageRegistryAuth
	TaskHash     string
	ArtifactHash string
}

type PrepareWorkerRequest struct {
	Image        string
	PullPolicy   ImagePullPolicy
	RegistryAuth *ImageRegistryAuth
	WorkerHash   string
}

type StartTaskRequest struct {
	Name                 string
	Engine               ContainerEngine
	Image                string
	PullPolicy           ImagePullPolicy
	RegistryAuth         *ImageRegistryAuth
	WorkflowRunID        string
	TaskRunID            string
	TaskHash             string
	ArtifactHash         string
	HostBlockRegistryDir string // Optional local override (used by qall-daemon when blocks already exist on disk)
	Token                string
	WorkerAddresses      []string
	EnvironmentVariables map[string]string
	Dataloaders          []DataloaderSpec
	Resources            ContainerResourceLimits
}

type StartWorkerRequest struct {
	Name                 string
	Engine               ContainerEngine
	Image                string
	PullPolicy           ImagePullPolicy
	RegistryAuth         *ImageRegistryAuth
	TaskRunID            string
	WorkerRunID          string
	WorkerHash           string
	HostBlockRegistryDir string // Optional local override
	Token                string
	Port                 string
	EnvironmentVariables map[string]string
	Resources            ContainerResourceLimits
}
