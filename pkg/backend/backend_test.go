package backend

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/qall-project/qall-runner/pkg/object"
)

func TestDataloaderMountTarget(t *testing.T) {
	valid := map[string]string{
		"my_bucket":    "/my_bucket",
		"./my_bucket/": "/my_bucket",
		"/data/mnist/": "/data/mnist",
		`data\nested`:  "/data/nested",
	}

	for input, want := range valid {
		got, err := dataloaderMountTarget(input)
		if err != nil {
			t.Errorf("dataloaderMountTarget(%q) unexpected error: %v", input, err)
			continue
		}

		if got != want {
			t.Errorf("dataloaderMountTarget(%q) = %q, want %q", input, got, want)
		}
	}

	invalid := []string{"", "/", "./", "../etc", "data/../secret", "/workdir", "/registry", "/run/secrets", "/proc"}

	for _, input := range invalid {
		if got, err := dataloaderMountTarget(input); err == nil {
			t.Errorf("dataloaderMountTarget(%q) expected error, got %q", input, got)
		}
	}
}

func TestRcloneDriverOpts(t *testing.T) {
	opts, err := rcloneDriverOpts(object.DataloaderSpec{
		Name: "train-data",
		Src:  "s3://my-bucket/datasets/v1/",
		Dst:  "datasets",
		Credentials: map[string]string{
			"AWS_ACCESS_KEY_ID":     "AKIA12345678",
			"AWS_SECRET_ACCESS_KEY": "super-secret-value\r\n",
			"region":                "fr-par",
			"endpoint_url":          "http://minio:9000",
		},
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	checks := map[string]string{
		"type":                 "s3",
		"path":                 "my-bucket/datasets/v1",
		"s3-access-key-id":     "AKIA12345678",
		"s3-secret-access-key": "super-secret-value",
		"s3-region":            "fr-par",
		"s3-endpoint":          "http://minio:9000",
		"s3-provider":          "Other",
		"s3-force-path-style":  "true",
		"s3-no-check-bucket":   "true",
	}

	for k, want := range checks {
		if got := opts[k]; got != want {
			t.Errorf("opts[%q] = %q, want %q", k, got, want)
		}
	}

	// Reject credentials embedded in URL.
	if _, err := rcloneDriverOpts(object.DataloaderSpec{
		Name: "bad-url",
		Src:  "s3://user:pass@my-bucket/path",
	}); err == nil {
		t.Fatal("expected error when credentials are embedded in URL")
	}

	// Reject unknown scheme.
	if _, err := rcloneDriverOpts(object.DataloaderSpec{
		Name: "bad-scheme",
		Src:  "ftp://host/file",
	}); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
}

func TestLocalDataloaderPolicyAndRestrictions(t *testing.T) {
	spec := []object.DataloaderSpec{
		{Name: "local", Src: "file:///tmp/safe-data", Dst: "data"},
	}

	// Cloud mode (AllowLocalDataloaders=false) must refuse file:// mounts.
	cloudBackend := &Backend{
		cfg: Config{
			SecretsDir:            "/tmp/qall-secrets",
			StateDir:              "/tmp/qall/runner",
			AllowLocalDataloaders: false,
		},
	}

	if _, err := cloudBackend.dataloaderMounts(context.Background(), "wf-1", "tr-1", spec); err == nil {
		t.Fatal("expected local dataloader to be rejected when AllowLocalDataloaders is false")
	}

	// Local mode (AllowLocalDataloaders=true) allows safe paths and rejects restricted ones.
	localBackend := &Backend{
		cfg: Config{
			SecretsDir:            "/tmp/qall-secrets",
			StateDir:              "/tmp/qall/runner",
			AllowLocalDataloaders: true,
		},
	}

	mounts, err := localBackend.dataloaderMounts(context.Background(), "wf-1", "tr-1", spec)
	if err != nil {
		t.Fatalf("unexpected error for allowed local dataloader: %v", err)
	}

	if len(mounts) != 1 || mounts[0].Source != "/tmp/safe-data" || mounts[0].Target != "/data" || !mounts[0].ReadOnly {
		t.Fatalf("unexpected local mount: %+v", mounts)
	}

	for _, forbidden := range []string{"/", "/var/run/docker.sock", "/tmp/qall-secrets/t.token", "/tmp/qall/runner/cache"} {
		_, err := localBackend.dataloaderMounts(context.Background(), "wf-1", "tr-1", []object.DataloaderSpec{
			{Name: "bad", Src: "file://" + forbidden, Dst: "data"},
		})

		if err == nil {
			t.Errorf("expected forbidden local source %q to be rejected", forbidden)
		}
	}
}

func TestRedactErrorValues(t *testing.T) {
	sentinel := errors.New("boom with super-secret-key-999 and fr-par")
	redacted := redactErrorValues(sentinel, "super-secret-key-999", "fr-par")

	if strings.Contains(redacted.Error(), "super-secret-key-999") {
		t.Fatalf("secret leaked in error message: %s", redacted.Error())
	}

	if !strings.Contains(redacted.Error(), "fr-par") {
		t.Fatalf("short non-secret value should not be redacted: %s", redacted.Error())
	}

	if !errors.Is(redacted, sentinel) {
		t.Fatal("expected errors.Is chain to be preserved")
	}
}

func TestBuildContainerResources(t *testing.T) {
	resByIDs := buildContainerResources(object.ContainerResourceLimits{
		NanoCPUs:     2_000_000_000,
		MemoryBytes:  4 * 1024 * 1024 * 1024,
		GPUCount:     2,
		GPUDeviceIDs: []string{"0", "2"},
	})

	if resByIDs.NanoCPUs != 2_000_000_000 || resByIDs.Memory != 4*1024*1024*1024 {
		t.Fatalf("unexpected CPU/Memory limits: %+v", resByIDs)
	}

	if len(resByIDs.DeviceRequests) != 1 || !slices.Equal(resByIDs.DeviceRequests[0].DeviceIDs, []string{"0", "2"}) {
		t.Fatalf("expected GPUDeviceIDs to take precedence, got %+v", resByIDs.DeviceRequests)
	}

	resByCount := buildContainerResources(object.ContainerResourceLimits{GPUCount: 1})
	if len(resByCount.DeviceRequests) != 1 || resByCount.DeviceRequests[0].Count != 1 {
		t.Fatalf("expected GPUCount=1 device request, got %+v", resByCount.DeviceRequests)
	}
}

func TestBuildEnvVars(t *testing.T) {
	env := buildEnvVars(
		map[string]string{
			"FOO":        "bar\nbaz",
			"BAD=KEY":    "ignored",
			"  ":         "ignored",
			"QALL_TOKEN": "user-val",
		},
		"PYTHONUNBUFFERED=1",
		"QALL_TOKEN=reserved-val",
	)

	if !slices.Contains(env, "FOO=barbaz") {
		t.Fatalf("expected sanitized FOO env var, got %v", env)
	}

	for _, kv := range env {
		if strings.HasPrefix(kv, "BAD=KEY") {
			t.Fatalf("invalid key should have been skipped: %v", env)
		}
	}

	// Reserved entries must appear last so they override user duplicates.
	if env[len(env)-1] != "QALL_TOKEN=reserved-val" {
		t.Fatalf("expected reserved env var at the end, got %v", env)
	}
}

func TestEncodeRegistryAuth(t *testing.T) {
	empty, err := encodeRegistryAuth(nil)
	if err != nil || empty != "" {
		t.Fatalf("expected empty header for nil auth, got %q err=%v", empty, err)
	}

	encoded, err := encodeRegistryAuth(&object.ImageRegistryAuth{
		ServerAddress: "rg.fr-par.scw.cloud",
		Username:      "nologin",
		Password:      "secret-token",
	})

	if err != nil {
		t.Fatal(err)
	}

	raw, err := base64.URLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}

	var decoded map[string]string
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}

	if decoded["username"] != "nologin" || decoded["password"] != "secret-token" || decoded["serveraddress"] != "rg.fr-par.scw.cloud" {
		t.Fatalf("unexpected decoded auth: %+v", decoded)
	}
}

func TestDrainDockerJSONStream(t *testing.T) {
	okStream := `{"status":"Pulling from library/python"}{"status":"Download complete"}`
	if err := drainDockerJSONStream(strings.NewReader(okStream)); err != nil {
		t.Fatalf("expected clean stream, got %v", err)
	}

	errStream := `{"status":"Pulling"}{"error":"manifest unknown"}`
	err := drainDockerJSONStream(strings.NewReader(errStream))
	if err == nil || !strings.Contains(err.Error(), "manifest unknown") {
		t.Fatalf("expected stream error to surface, got %v", err)
	}
}

func TestClassifyDataloaderErr(t *testing.T) {
	if !errors.Is(classifyDataloaderErr(context.DeadlineExceeded), object.ErrDataloaderTimeout) {
		t.Fatal("expected DeadlineExceeded to classify as ErrDataloaderTimeout")
	}

	if !errors.Is(classifyDataloaderErr(errors.New(`plugin "rclone" not found`)), object.ErrDataloaderDependencyMissing) {
		t.Fatal("expected missing plugin error to classify as ErrDataloaderDependencyMissing")
	}

	if !errors.Is(classifyDataloaderErr(errors.New("i/o error")), object.ErrDataloaderMountFailed) {
		t.Fatal("expected generic error to classify as ErrDataloaderMountFailed")
	}
}
