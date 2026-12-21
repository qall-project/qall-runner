package backend

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"golang.org/x/sync/singleflight"

	"github.com/qall-project/qall-runner/pkg/object"
)

const (
	containerRegistryDir = "/registry"
	containerTokenPath   = "/run/secrets/qall_token"
	containerSandboxDir  = "/workdir"
)

type Config struct {
	DaemonAddr            string
	DaemonGRPCPort        string
	NetworkName           string
	DefaultEngine         object.ContainerEngine
	GVisorRuntimeName     string // Docker OCI runtime name for gVisor (default: "runsc")
	StateDir              string
	SecretsDir            string
	SandboxDir            string
	AllowLocalDataloaders bool // Enable file:// host bind mounts (true for qall-daemon, false for cloud daemon-worker)
	StopTimeoutSeconds    int
}

func (c *Config) setDefaults() {
	if c.DaemonGRPCPort == "" {
		c.DaemonGRPCPort = "50053"
	}

	if c.NetworkName == "" {
		c.NetworkName = "qall-network"
	}

	if c.DefaultEngine == "" {
		c.DefaultEngine = object.EngineDocker
	}

	if c.GVisorRuntimeName == "" {
		c.GVisorRuntimeName = "runsc"
	}

	if c.StateDir == "" {
		c.StateDir = "/tmp/qall/runner"
	}

	if c.SecretsDir == "" {
		c.SecretsDir = "/tmp/qall-secrets"
	}

	if c.SandboxDir == "" {
		c.SandboxDir = "/tmp/qall/unifs"
	}

	if c.StopTimeoutSeconds <= 0 {
		c.StopTimeoutSeconds = 10
	}
}

type Backend struct {
	client     *client.Client
	cfg        Config
	daemonAddr string
	logger     *slog.Logger
	pullGroup  singleflight.Group
}

func NewBackend(ctx context.Context, cfg Config, logger *slog.Logger) (*Backend, error) {
	cfg.setDefaults()

	if logger == nil {
		logger = slog.Default()
	}

	cli, err := client.New(client.FromEnv)

	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}

	b := &Backend{
		client: cli,
		cfg:    cfg,
		logger: logger,
	}

	if cfg.DefaultEngine == object.EngineGVisor {
		if err := b.verifyOCIRuntime(ctx, cfg.GVisorRuntimeName); err != nil {
			_ = cli.Close()
			return nil, err
		}
	}

	networkID, err := b.ensureNetwork(ctx, cfg.NetworkName)

	if err != nil {
		_ = cli.Close()
		return nil, err
	}

	host, containerized, err := resolveDaemonHost(ctx, cli, networkID, cfg.DaemonAddr, logger)

	if err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("resolve daemon address: %w", err)
	}

	if containerized {
		_, err = cli.NetworkConnect(ctx, networkID, client.NetworkConnectOptions{
			Container:      host,
			EndpointConfig: &network.EndpointSettings{},
		})

		if err != nil && !strings.Contains(err.Error(), "already exists") {
			_ = cli.Close()
			return nil, fmt.Errorf("connect daemon container to %s: %w", cfg.NetworkName, err)
		}
	}

	b.daemonAddr = fmt.Sprintf("%s:%s", host, cfg.DaemonGRPCPort)

	return b, nil
}

func (b *Backend) Close() error {
	if b.client != nil {
		return b.client.Close()
	}

	return nil
}

func (b *Backend) PullImage(
	ctx context.Context,
	image string,
	policy object.ImagePullPolicy,
	auth *object.ImageRegistryAuth,
	onPull func(),
) error {
	image = strings.TrimSpace(image)

	if image == "" {
		return fmt.Errorf("image reference is required")
	}

	if policy == "" {
		policy = object.PullIfNotPresent
	}

	if policy == object.PullNever {
		if _, err := b.client.ImageInspect(ctx, image); err != nil {
			return fmt.Errorf("image %q not present locally (pull policy: never): %w", image, err)
		}

		return nil
	}

	_, err, _ := b.pullGroup.Do(image, func() (any, error) {
		if policy == object.PullIfNotPresent {
			if _, inspectErr := b.client.ImageInspect(ctx, image); inspectErr == nil {
				return nil, nil
			}
		}

		if onPull != nil {
			onPull()
		}

		authHeader, err := encodeRegistryAuth(auth)

		if err != nil {
			return nil, err
		}

		b.logger.Info("pulling container image", slog.String("image", image))

		resp, err := b.client.ImagePull(ctx, image, client.ImagePullOptions{
			RegistryAuth: authHeader,
		})

		if err != nil {
			return nil, fmt.Errorf("pull image %q: %w", image, err)
		}
		defer resp.Close()

		if err := drainDockerJSONStream(resp); err != nil {
			return nil, fmt.Errorf("pull image %q stream: %w", image, err)
		}

		return nil, nil
	})

	return err
}

func (b *Backend) RemoveImage(ctx context.Context, image string) error {
	image = strings.TrimSpace(image)

	if image == "" {
		return nil
	}

	_, err := b.client.ImageRemove(ctx, image, client.ImageRemoveOptions{
		Force:         false,
		PruneChildren: true,
	})

	if err != nil && !errdefs.IsNotFound(err) && !errdefs.IsConflict(err) {
		return fmt.Errorf("remove image %s: %w", image, err)
	}

	return nil
}

func (b *Backend) StartTaskContainer(
	ctx context.Context,
	req object.StartTaskRequest,
	hostRegistryDir string,
) (object.ContainerHandle, error) {
	ociRuntime, err := b.resolveOCIRuntime(ctx, req.Engine)

	if err != nil {
		return object.ContainerHandle{}, err
	}

	tokenPath, err := b.writeTokenFile(req.TaskRunID, req.Token)

	if err != nil {
		return object.ContainerHandle{}, err
	}

	cleanupToken := func() { _ = os.Remove(tokenPath) }

	sandboxHostDir, err := b.prepareSandboxDir(req.WorkflowRunID)

	if err != nil {
		cleanupToken()
		return object.ContainerHandle{}, err
	}

	mounts := []mount.Mount{
		{
			Type:     mount.TypeBind,
			Source:   hostRegistryDir,
			Target:   containerRegistryDir,
			ReadOnly: true,
		},
		{
			Type:     mount.TypeBind,
			Source:   tokenPath,
			Target:   containerTokenPath,
			ReadOnly: true,
		},
		{
			Type:     mount.TypeBind,
			Source:   sandboxHostDir,
			Target:   containerSandboxDir,
			ReadOnly: false,
		},
	}

	var dataloaderVolumes []string

	if len(req.Dataloaders) > 0 {
		dlMounts, err := b.dataloaderMounts(ctx, req.WorkflowRunID, req.TaskRunID, req.Dataloaders)

		if err != nil {
			cleanupToken()
			return object.ContainerHandle{}, err
		}

		mounts = append(mounts, dlMounts...)
		dataloaderVolumes = volumeMountSources(dlMounts)
	}

	cmd := []string{
		"uv", "run", "qall", "task", "run",
		req.TaskHash, req.TaskRunID,
		"--block-registry", containerRegistryDir,
	}

	if req.ArtifactHash != "" {
		cmd = append(cmd, "--artifact-hash", req.ArtifactHash)
	}

	for _, wa := range req.WorkerAddresses {
		cmd = append(cmd, "--worker-address", wa)
	}

	env := buildEnvVars(req.EnvironmentVariables,
		"PYTHONUNBUFFERED=1",
		fmt.Sprintf("QALL_DAEMON_ADDRESS=%s", b.daemonAddr),
		fmt.Sprintf("QALL_TOKEN_PATH=%s", containerTokenPath),
		fmt.Sprintf("QALL_WORKFLOW_RUN_ID=%s", req.WorkflowRunID),
	)

	containerName := req.Name
	if containerName == "" {
		containerName = "qall-task-" + req.TaskRunID
	}

	resp, err := b.client.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: containerName,
		Config: &container.Config{
			Image: req.Image,
			Env:   env,
			Cmd:   cmd,
			Labels: map[string]string{
				object.LabelManagedKey:     object.LabelManagedValue,
				object.LabelRoleKey:        object.RoleTask,
				object.LabelWorkflowRunKey: req.WorkflowRunID,
				object.LabelRunIDKey:       req.TaskRunID,
			},
		},
		HostConfig: &container.HostConfig{
			Mounts:      mounts,
			NetworkMode: container.NetworkMode(b.cfg.NetworkName),
			Runtime:     ociRuntime,
			Resources:   buildContainerResources(req.Resources),
		},
	})

	if err != nil {
		cleanupToken()
		b.removeDataloaderVolumesBestEffort(ctx, dataloaderVolumes)

		if dlErr := containerDataloaderError("container-create", err, dataloaderVolumes); dlErr != nil {
			return object.ContainerHandle{}, dlErr
		}

		return object.ContainerHandle{}, fmt.Errorf("create task container: %w", err)
	}

	if _, err := b.client.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		cleanupToken()
		b.removeContainerBestEffort(resp.ID)
		b.removeDataloaderVolumesBestEffort(ctx, dataloaderVolumes)

		if dlErr := containerDataloaderError("container-start", err, dataloaderVolumes); dlErr != nil {
			return object.ContainerHandle{}, dlErr
		}

		return object.ContainerHandle{}, fmt.Errorf("start task container: %w", err)
	}

	b.logger.Info("task container started",
		slog.String("container_id", shortID(resp.ID)),
		slog.String("task_run_id", req.TaskRunID),
		slog.String("runtime", runtimeLogName(ociRuntime)),
	)

	return object.ContainerHandle{ContainerID: resp.ID}, nil
}

func (b *Backend) StartWorkerContainer(
	ctx context.Context,
	req object.StartWorkerRequest,
	hostRegistryDir string,
) (object.ContainerHandle, error) {
	ociRuntime, err := b.resolveOCIRuntime(ctx, req.Engine)

	if err != nil {
		return object.ContainerHandle{}, err
	}

	port := strings.TrimSpace(req.Port)
	if port == "" {
		port = "50055"
	}

	tokenPath, err := b.writeTokenFile(req.WorkerRunID, req.Token)

	if err != nil {
		return object.ContainerHandle{}, err
	}

	cleanupToken := func() { _ = os.Remove(tokenPath) }

	mounts := []mount.Mount{
		{
			Type:     mount.TypeBind,
			Source:   hostRegistryDir,
			Target:   containerRegistryDir,
			ReadOnly: true,
		},
		{
			Type:     mount.TypeBind,
			Source:   tokenPath,
			Target:   containerTokenPath,
			ReadOnly: true,
		},
	}

	cmd := []string{
		"uv", "run", "qall", "worker", "run",
		req.WorkerHash,
		"--block-registry", containerRegistryDir,
		"--port", port,
	}

	env := buildEnvVars(req.EnvironmentVariables,
		"PYTHONUNBUFFERED=1",
		fmt.Sprintf("TASK_RUN_ID=%s", req.TaskRunID),
		fmt.Sprintf("QALL_TOKEN_PATH=%s", containerTokenPath),
		fmt.Sprintf("QALL_DAEMON_ADDRESS=%s", b.daemonAddr),
	)

	containerName := req.Name
	if containerName == "" {
		containerName = "qall-worker-" + req.WorkerRunID
	}

	resp, err := b.client.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: containerName,
		Config: &container.Config{
			Image: req.Image,
			Env:   env,
			Cmd:   cmd,
			Labels: map[string]string{
				object.LabelManagedKey: object.LabelManagedValue,
				object.LabelRoleKey:    object.RoleWorker,
				object.LabelRunIDKey:   req.WorkerRunID,
			},
		},
		HostConfig: &container.HostConfig{
			Mounts:      mounts,
			NetworkMode: container.NetworkMode(b.cfg.NetworkName),
			Runtime:     ociRuntime,
			Resources:   buildContainerResources(req.Resources),
		},
	})

	if err != nil {
		cleanupToken()
		return object.ContainerHandle{}, fmt.Errorf("create worker container: %w", err)
	}

	if _, err := b.client.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		cleanupToken()
		b.removeContainerBestEffort(resp.ID)
		return object.ContainerHandle{}, fmt.Errorf("start worker container: %w", err)
	}

	b.logger.Info("worker container started",
		slog.String("container_id", shortID(resp.ID)),
		slog.String("worker_run_id", req.WorkerRunID),
		slog.String("task_run_id", req.TaskRunID),
		slog.String("runtime", runtimeLogName(ociRuntime)),
	)

	return object.ContainerHandle{
		ContainerID: resp.ID,
		Address:     fmt.Sprintf("%s:%s", containerName, port),
	}, nil
}

func (b *Backend) InspectContainer(ctx context.Context, containerID string) (object.ContainerState, error) {
	inspect, err := b.client.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})

	if err != nil {
		if errdefs.IsNotFound(err) {
			return object.ContainerState{Status: object.StatusUnknown}, nil
		}

		return object.ContainerState{}, err
	}

	st := inspect.Container.State

	if st == nil {
		return object.ContainerState{Status: object.StatusUnknown}, fmt.Errorf("missing container state for %s", containerID)
	}

	out := object.ContainerState{
		ExitCode:  int32(st.ExitCode),
		OOMKilled: st.OOMKilled,
		Error:     st.Error,
	}

	if t, err := time.Parse(time.RFC3339Nano, st.StartedAt); err == nil && !t.IsZero() {
		out.StartedAt = t
	}

	if t, err := time.Parse(time.RFC3339Nano, st.FinishedAt); err == nil && !t.IsZero() {
		out.FinishedAt = t
	}

	switch st.Status {
	case "running", "restarting":
		out.Status = object.StatusRunning
	case "created", "paused":
		out.Status = object.StatusPending
	case "exited":
		if st.ExitCode == 0 && !st.OOMKilled {
			out.Status = object.StatusDone
		} else {
			out.Status = object.StatusError
		}
	default:
		out.Status = object.StatusError
	}

	return out, nil
}

func (b *Backend) WaitContainer(ctx context.Context, containerID string) (object.ContainerState, error) {
	waitRes := b.client.ContainerWait(ctx, containerID, client.ContainerWaitOptions{
		Condition: container.WaitConditionNotRunning,
	})

	select {
	case <-ctx.Done():
		return object.ContainerState{}, ctx.Err()
	case err := <-waitRes.Error:
		if err != nil {
			return object.ContainerState{}, fmt.Errorf("wait container %s: %w", containerID, err)
		}
	case <-waitRes.Result:
	}

	return b.InspectContainer(ctx, containerID)
}

func (b *Backend) TailLogs(ctx context.Context, containerID string, tailLines int) (string, error) {
	tail := "200"
	if tailLines > 0 {
		tail = strconv.Itoa(tailLines)
	}

	logs, err := b.client.ContainerLogs(ctx, containerID, client.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Tail:       tail,
	})

	if err != nil {
		return "", fmt.Errorf("read container logs %s: %w", containerID, err)
	}
	defer logs.Close()

	raw, err := io.ReadAll(io.LimitReader(logs, 64*1024))

	if err != nil {
		return "", err
	}

	return string(bytes.ToValidUTF8(raw, []byte("?"))), nil
}

func (b *Backend) StopContainer(ctx context.Context, containerID string) error {
	if containerID == "" {
		return nil
	}

	timeout := b.cfg.StopTimeoutSeconds
	_, err := b.client.ContainerStop(ctx, containerID, client.ContainerStopOptions{
		Timeout: &timeout,
	})

	if err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("stop container %s: %w", containerID, err)
	}

	return nil
}

func (b *Backend) RemoveContainer(ctx context.Context, containerID, runID string) error {
	if containerID != "" {
		opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
		defer cancel()

		_, err := b.client.ContainerRemove(opCtx, containerID, client.ContainerRemoveOptions{Force: true})

		if err != nil && !errdefs.IsNotFound(err) {
			return fmt.Errorf("remove container %s: %w", containerID, err)
		}
	}

	if runID != "" && validatePathSegment("run_id", runID) == nil {
		_ = os.Remove(filepath.Join(b.cfg.SecretsDir, runID+".token"))
	}

	return nil
}

func (b *Backend) StopAllManaged(ctx context.Context) error {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	filters := make(client.Filters).Add("label", object.LabelManagedKey+"="+object.LabelManagedValue)
	containers, err := b.client.ContainerList(opCtx, client.ContainerListOptions{
		Filters: filters,
	})

	if err != nil {
		return fmt.Errorf("list managed containers: %w", err)
	}

	var errs []error

	for _, c := range containers.Items {
		if err := b.StopContainer(opCtx, c.ID); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (b *Backend) ReapTaskVolumes(ctx context.Context, taskRunID string) error {
	return b.reapVolumesByLabel(ctx, object.DataloaderLabelTaskRunID, taskRunID)
}

func (b *Backend) ReapWorkflowRunVolumes(ctx context.Context, workflowRunID string) error {
	return b.reapVolumesByLabel(ctx, object.DataloaderLabelWorkflowRunID, workflowRunID)
}

func (b *Backend) RemoveWorkflowSandbox(workflowRunID string) error {
	if err := validatePathSegment("workflow_run_id", workflowRunID); err != nil {
		return err
	}

	return os.RemoveAll(filepath.Join(b.cfg.SandboxDir, workflowRunID))
}

func (b *Backend) RemoveWorkflowRunVolumes(ctx context.Context, workflowRunID string, names []string) error {
	if len(names) == 0 || workflowRunID == "" {
		return nil
	}

	wanted := make(map[string]bool, len(names))
	for _, n := range names {
		if n != "" {
			wanted[n] = true
		}
	}

	if len(wanted) == 0 {
		return nil
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	filters := make(client.Filters).Add("label", object.DataloaderLabelWorkflowRunID+"="+workflowRunID)
	volumes, err := b.client.VolumeList(opCtx, client.VolumeListOptions{Filters: filters})

	if err != nil {
		return fmt.Errorf("list dataloader volumes of workflow run %s: %w", workflowRunID, err)
	}

	var errs []error

	for _, vol := range volumes.Items {
		if !wanted[vol.Labels[object.DataloaderLabelDataloader]] {
			continue
		}

		if err := b.removeDataloaderVolume(ctx, vol.Name); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (b *Backend) resolveOCIRuntime(ctx context.Context, requested object.ContainerEngine) (string, error) {
	engine := requested
	if engine == "" {
		engine = b.cfg.DefaultEngine
	}

	switch engine {
	case object.EngineDocker:
		return "", nil
	case object.EngineGVisor:
		if b.cfg.DefaultEngine != object.EngineGVisor {
			if err := b.verifyOCIRuntime(ctx, b.cfg.GVisorRuntimeName); err != nil {
				return "", err
			}
		}

		return b.cfg.GVisorRuntimeName, nil
	default:
		return "", fmt.Errorf("unsupported runtime engine %q", engine)
	}
}

func (b *Backend) verifyOCIRuntime(ctx context.Context, runtimeName string) error {
	info, err := b.client.Info(ctx, client.InfoOptions{})

	if err != nil {
		return fmt.Errorf("inspect docker daemon info for runtime %q: %w", runtimeName, err)
	}

	if _, ok := info.Info.Runtimes[runtimeName]; !ok {
		return fmt.Errorf(
			"gVisor OCI runtime %q is not registered on the Docker daemon (install runsc and register it under \"runtimes\" in /etc/docker/daemon.json)",
			runtimeName,
		)
	}

	return nil
}

func (b *Backend) ensureNetwork(ctx context.Context, networkName string) (string, error) {
	networks, err := b.client.NetworkList(ctx, client.NetworkListOptions{})

	if err != nil {
		return "", fmt.Errorf("list docker networks: %w", err)
	}

	for _, netw := range networks.Items {
		if netw.Name == networkName {
			return netw.ID, nil
		}
	}

	resp, err := b.client.NetworkCreate(ctx, networkName, client.NetworkCreateOptions{
		Driver: "bridge",
	})

	if err != nil {
		return "", fmt.Errorf("create docker network %s: %w", networkName, err)
	}

	b.logger.Info("created docker network", slog.String("network", networkName))

	return resp.ID, nil
}

func (b *Backend) writeTokenFile(runID, token string) (string, error) {
	if err := validatePathSegment("run_id", runID); err != nil {
		return "", err
	}

	if err := os.MkdirAll(b.cfg.SecretsDir, 0o700); err != nil {
		return "", fmt.Errorf("create secrets dir: %w", err)
	}

	tokenPath := filepath.Join(b.cfg.SecretsDir, runID+".token")
	_ = os.Remove(tokenPath)

	if err := os.WriteFile(tokenPath, []byte(token), 0o400); err != nil {
		return "", fmt.Errorf("write token file: %w", err)
	}

	return tokenPath, nil
}

func (b *Backend) prepareSandboxDir(workflowRunID string) (string, error) {
	if err := validatePathSegment("workflow_run_id", workflowRunID); err != nil {
		return "", err
	}

	sandboxDir := filepath.Join(b.cfg.SandboxDir, workflowRunID)

	if err := os.MkdirAll(sandboxDir, 0o777); err != nil {
		return "", fmt.Errorf("create sandbox dir %s: %w", sandboxDir, err)
	}

	return sandboxDir, nil
}

func (b *Backend) removeContainerBestEffort(containerID string) {
	if containerID == "" {
		return
	}

	opCtx, cancel := context.WithTimeout(context.Background(), dataloaderOpTimeout)
	defer cancel()

	if _, err := b.client.ContainerRemove(opCtx, containerID, client.ContainerRemoveOptions{Force: true}); err != nil && !errdefs.IsNotFound(err) {
		b.logger.Warn("failed to remove unstarted container", slog.String("container_id", containerID), slog.Any("error", err))
	}
}

func resolveDaemonHost(ctx context.Context, cli *client.Client, networkID, override string, logger *slog.Logger) (string, bool, error) {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return trimmed, false, nil
	}

	hostname, err := os.Hostname()

	if err != nil {
		return "", false, fmt.Errorf("read hostname: %w", err)
	}

	if _, inspectErr := cli.ContainerInspect(ctx, hostname, client.ContainerInspectOptions{}); inspectErr == nil {
		logger.Info("daemon detected inside container", slog.String("container_id", hostname))
		return hostname, true, nil
	} else if !errdefs.IsNotFound(inspectErr) {
		return "", false, fmt.Errorf("inspect own container %q: %w", hostname, inspectErr)
	}

	netw, err := cli.NetworkInspect(ctx, networkID, client.NetworkInspectOptions{})

	if err != nil {
		return "", false, fmt.Errorf("inspect network %s: %w", networkID, err)
	}

	for _, ipam := range netw.Network.IPAM.Config {
		if ipam.Gateway.IsValid() {
			gateway := ipam.Gateway.String()
			logger.Info("daemon running on host, using bridge gateway", slog.String("gateway", gateway))
			return gateway, false, nil
		}
	}

	return "", false, fmt.Errorf("no gateway IP configured on docker network %s", networkID)
}

func buildContainerResources(limits object.ContainerResourceLimits) container.Resources {
	res := container.Resources{
		NanoCPUs: limits.NanoCPUs,
		Memory:   limits.MemoryBytes,
	}

	if len(limits.GPUDeviceIDs) > 0 {
		res.DeviceRequests = []container.DeviceRequest{
			{
				Driver:       "nvidia",
				DeviceIDs:    append([]string(nil), limits.GPUDeviceIDs...),
				Capabilities: [][]string{{"gpu"}},
			},
		}
	} else if limits.GPUCount != 0 {
		res.DeviceRequests = []container.DeviceRequest{
			{
				Driver:       "nvidia",
				Count:        limits.GPUCount,
				Capabilities: [][]string{{"gpu"}},
			},
		}
	}

	return res
}

func buildEnvVars(userVars map[string]string, reserved ...string) []string {
	env := make([]string, 0, len(userVars)+len(reserved))

	for k, v := range userVars {
		k = strings.TrimSpace(k)

		if k == "" || strings.ContainsAny(k, "=\r\n") {
			continue
		}

		v = strings.ReplaceAll(strings.ReplaceAll(v, "\r", ""), "\n", "")
		env = append(env, fmt.Sprintf("%s=%s", k, v))
	}

	return append(env, reserved...)
}

func encodeRegistryAuth(auth *object.ImageRegistryAuth) (string, error) {
	if auth == nil || (auth.Username == "" && auth.Password == "") {
		return "", nil
	}

	payload, err := json.Marshal(map[string]string{
		"username":      auth.Username,
		"password":      auth.Password,
		"serveraddress": auth.ServerAddress,
	})

	if err != nil {
		return "", fmt.Errorf("marshal registry auth: %w", err)
	}

	return base64.URLEncoding.EncodeToString(payload), nil
}

func drainDockerJSONStream(r io.Reader) error {
	dec := json.NewDecoder(r)

	for {
		var evt struct {
			Error string `json:"error"`
		}

		if err := dec.Decode(&evt); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return err
		}

		if evt.Error != "" {
			return errors.New(strings.TrimSpace(evt.Error))
		}
	}
}

func validatePathSegment(field, id string) error {
	if id == "" || id == "." || id == ".." {
		return fmt.Errorf("%s %q is not a valid identifier", field, id)
	}

	if strings.ContainsAny(id, `/\`) {
		return fmt.Errorf("%s %q must not contain path separators", field, id)
	}

	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%s %q must not contain control characters", field, id)
		}
	}

	return nil
}

func runtimeLogName(ociRuntime string) string {
	if ociRuntime == "" {
		return "default(runc)"
	}

	return ociRuntime
}

func shortID(id string) string {
	if len(id) <= 12 {
		return id
	}

	return id[:12]
}
