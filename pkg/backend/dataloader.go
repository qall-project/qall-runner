package backend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/plugin"
	"github.com/moby/moby/client"

	"github.com/qall-project/qall-runner/pkg/object"
)

const dataloaderOpTimeout = 30 * time.Second

var reservedDataloaderTargets = map[string]bool{
	"/workdir":     true,
	"/registry":    true,
	"/run":         true,
	"/run/secrets": true,
	"/proc":        true,
	"/sys":         true,
	"/dev":         true,
}

type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

func redactErrorValues(err error, secrets ...string) error {
	if err == nil {
		return nil
	}

	msg := err.Error()
	redacted := false

	for _, secret := range secrets {
		if len(secret) < 8 || !strings.Contains(msg, secret) {
			continue
		}

		msg = strings.ReplaceAll(msg, secret, "[redacted]")
		redacted = true
	}

	if !redacted {
		return err
	}

	return &redactedError{msg: msg, err: err}
}

func (b *Backend) dataloaderMounts(
	ctx context.Context,
	workflowRunID, taskRunID string,
	specs []object.DataloaderSpec,
) ([]mount.Mount, error) {
	if len(specs) == 0 {
		return nil, nil
	}

	hasRemote := false

	for _, spec := range specs {
		if isRemoteDataloaderSrc(spec.Src) {
			hasRemote = true
			continue
		}

		if !b.cfg.AllowLocalDataloaders {
			return nil, newDataloaderMountError(
				spec.Name,
				"mount-source",
				fmt.Errorf("local file:// dataloaders are disabled on this runner"),
				"use a remote object-storage source (s3://, gs://, az://)",
			)
		}

		if hostPath := extractLocalHostPath(spec.Src); hostPath != "" && b.isForbiddenLocalSource(hostPath) {
			return nil, newDataloaderMountError(
				spec.Name,
				"mount-source",
				fmt.Errorf("local dataloader path %q is restricted by the runner", hostPath),
				"point file:// dataloaders to a non-system data directory",
			)
		}
	}

	// Resolve local bind mounts up front so an invalid dst fails before any remote volume is created.
	localMounts, err := b.dataloaderLocalMounts(specs)
	if err != nil {
		return nil, err
	}

	if hasRemote {
		if err := b.ensureRclonePluginAvailable(ctx); err != nil {
			return nil, err
		}
	}

	var mounts []mount.Mount
	created := make([]string, 0, len(specs))
	seen := make(map[string]bool)

	cleanup := func() {
		rollbackCtx := context.WithoutCancel(ctx)
		for i := len(created) - 1; i >= 0; i-- {
			if err := b.removeDataloaderVolume(rollbackCtx, created[i]); err != nil {
				b.logger.Warn("failed to roll back dataloader volume",
					slog.String("volume", created[i]),
					slog.Any("error", err),
				)
			}
		}
	}

	for _, spec := range specs {
		if !isRemoteDataloaderSrc(spec.Src) {
			continue
		}

		target, err := dataloaderMountTarget(spec.Dst)
		if err != nil {
			cleanup()
			return nil, newDataloaderMountError(
				spec.Name,
				"mount-target",
				err,
				`choose a dst that is a relative sub-directory, e.g. "my_bucket" or "data/mnist"`,
			)
		}

		volName := dataloaderVolumeName(workflowRunID, taskRunID, spec.Name)
		key := volName + "|" + target
		if seen[key] {
			continue
		}
		seen[key] = true

		if _, err := b.ensureDataloaderVolume(ctx, workflowRunID, taskRunID, spec); err != nil {
			cleanup()
			return nil, err
		}

		created = append(created, volName)
		mounts = append(mounts, mount.Mount{
			Type:     mount.TypeVolume,
			Source:   volName,
			Target:   target,
			ReadOnly: false,
		})
	}

	for _, local := range localMounts {
		mounts = append(mounts, mount.Mount{
			Type:     mount.TypeBind,
			Source:   local.Source,
			Target:   local.Target,
			ReadOnly: true,
		})
	}

	return mounts, nil
}

func (b *Backend) ensureRclonePluginAvailable(ctx context.Context) error {
	arch := goruntime.GOARCH
	hint := dataloaderPluginHint(arch)

	if b.client == nil {
		return newDataloaderMountError("*", "preflight", object.ErrDataloaderDependencyMissing, hint)
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	if version, err := b.client.ServerVersion(opCtx, client.ServerVersionOptions{}); err == nil && version.Arch != "" {
		arch = version.Arch
		hint = dataloaderPluginHint(arch)
	}

	plugins, err := b.client.PluginList(opCtx, client.PluginListOptions{})
	if err != nil {
		return newDataloaderMountError("*", "preflight", fmt.Errorf("list Docker plugins: %w", err), hint)
	}

	for _, p := range plugins.Items {
		if !isRclonePlugin(p) {
			continue
		}

		if !p.Enabled {
			return newDataloaderMountError(
				"*",
				"preflight",
				fmt.Errorf("rclone Docker volume plugin %q is installed but disabled: %w", p.Name, object.ErrDataloaderDependencyMissing),
				hint+"; enable it with: docker plugin enable "+p.Name,
			)
		}

		return nil
	}

	return newDataloaderMountError(
		"*",
		"preflight",
		fmt.Errorf("rclone Docker volume plugin (alias %q) is not installed: %w", object.DataloaderPluginDriver, object.ErrDataloaderDependencyMissing),
		hint,
	)
}

func (b *Backend) ensureDataloaderVolume(
	ctx context.Context,
	workflowRunID, taskRunID string,
	spec object.DataloaderSpec,
) (string, error) {
	hint := dataloaderPluginHint(goruntime.GOARCH)

	if b.client == nil {
		return "", newDataloaderMountError(spec.Name, "volume-create", object.ErrDataloaderDependencyMissing, hint)
	}

	if err := validatePathSegment("dataloader_name", spec.Name); err != nil {
		return "", newDataloaderMountError(spec.Name, "volume-create", err, "dataloader names must be safe label values")
	}

	volName := dataloaderVolumeName(workflowRunID, taskRunID, spec.Name)
	opts, err := rcloneDriverOpts(spec)
	if err != nil {
		return "", newDataloaderMountError(
			spec.Name,
			"volume-create",
			redactErrorValues(err, credentialValues(spec)...),
			"check the dataloader source and credentials",
		)
	}

	labels := map[string]string{
		object.DataloaderLabelDataloader:    spec.Name,
		object.DataloaderLabelWorkflowRunID: workflowRunID,
		object.DataloaderLabelSrcHash:       shortDigest(spec.Src),
	}
	if taskRunID != "" {
		labels[object.DataloaderLabelTaskRunID] = taskRunID
	}

	create := func() error {
		opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
		defer cancel()

		_, err := b.client.VolumeCreate(opCtx, client.VolumeCreateOptions{
			Name:       volName,
			Driver:     object.DataloaderPluginDriver,
			DriverOpts: opts,
			Labels:     labels,
		})
		return err
	}

	err = create()
	if err != nil && isDataloaderVolumeConflict(err) {
		b.logger.Info("dataloader volume exists with stale options, recreating",
			slog.String("volume", volName),
			slog.String("dataloader", spec.Name),
		)

		if removeErr := b.removeDataloaderVolume(ctx, volName); removeErr != nil {
			return "", newDataloaderMountError(
				spec.Name,
				"volume-create",
				redactErrorValues(errors.Join(err, removeErr), credentialValues(spec)...),
				hint,
			)
		}

		err = create()
	}

	if err != nil {
		if targeted := unsupportedOptionHint(err); targeted != "" {
			hint = targeted
		}

		return "", newDataloaderMountError(
			spec.Name,
			"volume-create",
			redactErrorValues(err, credentialValues(spec)...),
			hint,
		)
	}

	b.logger.Info("dataloader volume ready",
		slog.String("volume", volName),
		slog.String("workflow_run_id", workflowRunID),
		slog.String("task_run_id", taskRunID),
		slog.String("dataloader", spec.Name),
	)

	return volName, nil
}

func (b *Backend) removeDataloaderVolume(ctx context.Context, volName string) error {
	if b.client == nil || volName == "" {
		return nil
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	if _, err := b.client.VolumeRemove(opCtx, volName, client.VolumeRemoveOptions{}); err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("remove dataloader volume %s: %w", volName, err)
	}

	return nil
}

func (b *Backend) removeDataloaderVolumesBestEffort(ctx context.Context, volumeNames []string) {
	rollbackCtx := context.WithoutCancel(ctx)
	for _, volName := range volumeNames {
		if err := b.removeDataloaderVolume(rollbackCtx, volName); err != nil {
			b.logger.Warn("failed to roll back dataloader volume",
				slog.String("volume", volName),
				slog.Any("error", err),
			)
		}
	}
}

func (b *Backend) reapVolumesByLabel(ctx context.Context, labelKey, labelVal string) error {
	if b.client == nil || labelVal == "" {
		return nil
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	filters := make(client.Filters).Add("label", labelKey+"="+labelVal)
	volumes, err := b.client.VolumeList(opCtx, client.VolumeListOptions{Filters: filters})
	if err != nil {
		return fmt.Errorf("list dataloader volumes (%s=%s): %w", labelKey, labelVal, err)
	}

	var errs []error
	for _, vol := range volumes.Items {
		if err := b.removeDataloaderVolume(ctx, vol.Name); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (b *Backend) isForbiddenLocalSource(cleanedPath string) bool {
	if cleanedPath == "/" || cleanedPath == "/var/run/docker.sock" || cleanedPath == "/run/docker.sock" {
		return true
	}

	for _, restricted := range []string{b.cfg.SecretsDir, b.cfg.StateDir} {
		if strings.TrimSpace(restricted) == "" {
			continue
		}
		root := filepath.Clean(restricted)
		if cleanedPath == root || strings.HasPrefix(cleanedPath, root+string(filepath.Separator)) {
			return true
		}
	}

	return false
}

type localMountPair struct {
	Source string
	Target string
}

func (b *Backend) dataloaderLocalMounts(specs []object.DataloaderSpec) ([]localMountPair, error) {
	var mounts []localMountPair
	seen := make(map[string]bool)

	for _, spec := range specs {
		hostPath := extractLocalHostPath(spec.Src)
		if hostPath == "" || b.isForbiddenLocalSource(hostPath) {
			continue
		}

		target, err := dataloaderMountTarget(spec.Dst)
		if err != nil {
			return nil, newDataloaderMountError(
				spec.Name,
				"mount-target",
				err,
				`choose a dst that is a relative sub-directory, e.g. "local_directory"`,
			)
		}

		key := hostPath + "|" + target
		if seen[key] {
			continue
		}
		seen[key] = true
		mounts = append(mounts, localMountPair{Source: hostPath, Target: target})
	}

	return mounts, nil
}

func rcloneDriverOpts(spec object.DataloaderSpec) (map[string]string, error) {
	src := strings.TrimSpace(spec.Src)
	if src == "" {
		return nil, fmt.Errorf("dataloader %q has an empty source", spec.Name)
	}

	parsed, err := url.Parse(src)
	if err != nil {
		// url.Error embeds the raw URL, which may carry credentials: never wrap it.
		return nil, fmt.Errorf("dataloader %q has an unparseable source URL", spec.Name)
	}

	if parsed.User != nil {
		return nil, fmt.Errorf("dataloader %q must pass credentials via the credentials map, not embedded in the source URL", spec.Name)
	}

	backend, err := rcloneBackendForScheme(parsed.Scheme)
	if err != nil {
		return nil, fmt.Errorf("dataloader %q: %w", spec.Name, err)
	}

	objectPath := strings.Trim(parsed.Host+"/"+strings.TrimPrefix(parsed.Path, "/"), "/")
	if objectPath == "" {
		return nil, fmt.Errorf("dataloader %q source %q does not name a bucket or container", spec.Name, parsed.Scheme+"://")
	}

	opts := map[string]string{
		"type":                    backend,
		"path":                    objectPath,
		"vfs-cache-mode":          "writes",
		"vfs-write-back":          "0s",
		"vfs-cache-max-age":       "0s",
		"vfs-cache-poll-interval": "10s",
		"vfs-cache-max-size":      "10G",
		"dir-cache-time":          "5s",
		"attr-timeout":            "1s",
		"read-only":               "false",
		"allow-other":             "true",
	}

	creds := normalisedCredentials(spec.Credentials)

	switch backend {
	case "s3":
		// Avoid HeadBucket/CreateBucket on first write when creds only grant object-level access.
		opts["s3-no-check-bucket"] = "true"
		if v := lookupCredential(creds, "key", "access_key", "access_key_id", "aws_access_key_id", "access-key-id"); v != "" {
			opts["s3-access-key-id"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "secret", "secret_key", "secret_access_key", "aws_secret_access_key", "secret-access-key"); v != "" {
			opts["s3-secret-access-key"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "token", "session_token", "aws_session_token"); v != "" {
			opts["s3-session-token"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "region", "region_name"); v != "" {
			opts["s3-region"] = sanitiseOptionValue(v)
		}
		if endpoint := lookupCredential(creds, "endpoint_url", "endpoint", "client_kwargs_endpoint_url"); endpoint != "" {
			opts["s3-endpoint"] = sanitiseOptionValue(endpoint)
			opts["s3-provider"] = "Other"
			opts["s3-force-path-style"] = "true"
		}
	case "gs":
		if v := lookupCredential(creds, "token", "access_token"); v != "" {
			opts["gs-token"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "project", "project_id"); v != "" {
			opts["gs-project-id"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "key", "client_id"); v != "" {
			opts["gs-client-id"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "secret", "client_secret"); v != "" {
			opts["gs-client-secret"] = sanitiseOptionValue(v)
		}
	case "azureblob":
		if v := lookupCredential(creds, "account_name", "account", "accountname", "azaccount"); v != "" {
			opts["azureblob-account"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "account_key", "accountkey", "key", "account-key"); v != "" {
			opts["azureblob-key"] = sanitiseOptionValue(v)
		}
	}

	return opts, nil
}

func rcloneBackendForScheme(scheme string) (string, error) {
	switch strings.ToLower(scheme) {
	case "s3", "s3a", "s3n":
		return "s3", nil
	case "gs", "gcs":
		return "gs", nil
	case "az", "azureblob", "adl":
		return "azureblob", nil
	default:
		return "", fmt.Errorf(
			"unsupported dataloader backend %q: supported schemes are s3:// (s3, s3a, s3n), gs:// (gs, gcs) and az:// (azureblob, adl)",
			scheme,
		)
	}
}

func normalizeDst(dst string) (string, error) {
	if strings.TrimSpace(dst) == "" {
		return "", fmt.Errorf("dataloader dst must not be empty")
	}

	norm := strings.ReplaceAll(strings.TrimSpace(dst), `\`, "/")
	for strings.HasPrefix(norm, "./") {
		norm = norm[2:]
	}
	norm = strings.Trim(norm, "/")

	if norm == "" {
		return "", fmt.Errorf("dataloader dst %q must point to a sub-directory, not the root", dst)
	}

	parts := strings.Split(norm, "/")
	kept := make([]string, 0, len(parts))

	for _, part := range parts {
		if part == ".." {
			return "", fmt.Errorf("dataloader dst %q must not contain '..' path traversal", dst)
		}
		if part != "" && part != "." {
			kept = append(kept, part)
		}
	}

	if len(kept) == 0 {
		return "", fmt.Errorf("dataloader dst %q normalized to an empty mount point", dst)
	}

	return strings.Join(kept, "/"), nil
}

func dataloaderMountTarget(dst string) (string, error) {
	norm, err := normalizeDst(dst)
	if err != nil {
		return "", err
	}

	target := "/" + norm
	if reservedDataloaderTargets[target] {
		return "", fmt.Errorf("dataloader dst %q maps to reserved container path %q", dst, target)
	}

	return target, nil
}

func dataloaderVolumeName(workflowRunID, taskRunID, name string) string {
	return "qall-dl-" + shortDigest(workflowRunID+"|"+taskRunID+"|"+name)
}

func shortDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

func isRemoteDataloaderSrc(src string) bool {
	parsed, err := url.Parse(strings.TrimSpace(src))
	if err != nil {
		return false
	}

	scheme := strings.ToLower(parsed.Scheme)
	return scheme != "" && scheme != "file"
}

func extractLocalHostPath(src string) string {
	src = strings.TrimSpace(src)
	if src == "" || isRemoteDataloaderSrc(src) {
		return ""
	}

	if strings.HasPrefix(strings.ToLower(src), "file://") {
		src = src[len("file://"):]
	}

	cleaned := filepath.Clean(src)
	if !filepath.IsAbs(cleaned) {
		return ""
	}

	return cleaned
}

func normalisedCredentials(creds map[string]string) map[string]string {
	out := make(map[string]string, len(creds))
	for k, v := range creds {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			out[strings.ToLower(strings.TrimSpace(k))] = trimmed
		}
	}

	return out
}

func lookupCredential(creds map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := creds[k]; v != "" {
			return v
		}
	}

	return ""
}

func sanitiseOptionValue(v string) string {
	return strings.ReplaceAll(strings.ReplaceAll(v, "\r", ""), "\n", "")
}

func credentialValues(spec object.DataloaderSpec) []string {
	vals := make([]string, 0, len(spec.Credentials))
	for _, v := range spec.Credentials {
		vals = append(vals, v)
	}

	return vals
}

func isRclonePlugin(p plugin.Plugin) bool {
	name := strings.ToLower(p.Name)
	return name == object.DataloaderPluginDriver ||
		strings.HasPrefix(name, object.DataloaderPluginDriver+":") ||
		strings.HasPrefix(name, "rclone/docker-volume-rclone") ||
		strings.Contains(strings.ToLower(p.PluginReference), "rclone/docker-volume-rclone")
}

func isDataloaderVolumeConflict(err error) bool {
	if err == nil {
		return false
	}

	if errdefs.IsConflict(err) || errdefs.IsAlreadyExists(err) {
		return true
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exists") && (strings.Contains(msg, "option") || strings.Contains(msg, "different"))
}

func unsupportedOptionHint(err error) string {
	if err == nil {
		return ""
	}

	msg := err.Error()
	if !strings.Contains(strings.ToLower(msg), "unsupported backend option") {
		return ""
	}

	option := "one of the volume options"
	if start := strings.Index(msg, `"`); start >= 0 {
		rest := msg[start+1:]
		if end := strings.Index(rest, `"`); end >= 0 {
			option = "option " + msg[start:start+1+end+1]
		}
	}

	return fmt.Sprintf(
		"the installed rclone Docker volume plugin rejected %s as unsupported; upgrade the plugin: docker plugin upgrade rclone/docker-volume-rclone --grant-all-permissions rclone/docker-volume-rclone",
		option,
	)
}

func normalisePluginArch(arch string) string {
	switch strings.ToLower(strings.TrimSpace(arch)) {
	case "x86_64", "x86-64", "amd64":
		return "amd64"
	case "aarch64", "arm64", "arm64v8":
		return "arm64"
	case "armv7l", "armhf", "arm":
		return "arm"
	default:
		if strings.TrimSpace(arch) == "" {
			return goruntime.GOARCH
		}
		return strings.ToLower(strings.TrimSpace(arch))
	}
}

func dataloaderPluginHint(arch string) string {
	return fmt.Sprintf(
		"install the rclone Docker volume plugin on the host: docker plugin install rclone/docker-volume-rclone:%s --alias rclone --grant-all-permissions; on Linux also install fuse3 and ensure /dev/fuse is available, or run 'qall dataloader setup' to automate this",
		normalisePluginArch(arch),
	)
}

func newDataloaderMountError(dataloader, stage string, err error, hint string) *object.DataloaderMountError {
	return &object.DataloaderMountError{
		Dataloader: dataloader,
		Stage:      stage,
		Err:        classifyDataloaderErr(err),
		Hint:       hint,
	}
}

func classifyDataloaderErr(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, object.ErrDataloaderDependencyMissing) ||
		errors.Is(err, object.ErrDataloaderTimeout) ||
		errors.Is(err, object.ErrDataloaderMountFailed) {
		return err
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errdefs.IsDeadlineExceeded(err) {
		return errors.Join(object.ErrDataloaderTimeout, err)
	}

	if isDataloaderDependencyError(err) {
		return errors.Join(object.ErrDataloaderDependencyMissing, err)
	}

	return errors.Join(object.ErrDataloaderMountFailed, err)
}

func isDataloaderDependencyError(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, object.ErrDataloaderDependencyMissing) {
		return true
	}

	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"no such plugin",
		"plugin not found",
		`plugin "rclone" not found`,
		"plugin rclone not found",
		"looking up volume plugin",
		"legacy plugin",
		"is disabled",
		"fuse",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}

	return false
}

func volumeMountSources(mounts []mount.Mount) []string {
	var out []string
	for _, m := range mounts {
		if m.Type == mount.TypeVolume && m.Source != "" {
			out = append(out, m.Source)
		}
	}

	return out
}

func containerDataloaderError(stage string, err error, volumeNames []string) error {
	if err == nil {
		return nil
	}

	msg := strings.ToLower(err.Error())
	related := strings.Contains(msg, "plugin") || strings.Contains(msg, "fuse") || strings.Contains(msg, "volume")

	if !related {
		for _, name := range volumeNames {
			if name != "" && strings.Contains(err.Error(), name) {
				related = true
				break
			}
		}
	}

	if !related {
		return nil
	}

	return newDataloaderMountError("*", stage, err, dataloaderPluginHint(goruntime.GOARCH))
}
