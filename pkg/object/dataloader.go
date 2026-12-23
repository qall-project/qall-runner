package object

import (
	"errors"
	"fmt"
	"strings"
)

const DataloaderPluginDriver = "rclone"

const (
	DataloaderLabelDataloader    = "qall.dataloader"
	DataloaderLabelWorkflowRunID = "qall.workflow_run_id"
	DataloaderLabelTaskRunID     = "qall.task_run_id"
	DataloaderLabelSrcHash       = "qall.dataloader_src_hash"
)

var (
	ErrDataloaderDependencyMissing = errors.New("dataloader host dependency missing")
	ErrDataloaderMountFailed       = errors.New("dataloader volume mount failed")
	ErrDataloaderTimeout           = errors.New("dataloader volume operation timed out")
	ErrIntegrityViolation          = errors.New("cryptographic integrity violation")
)

type DataloaderSpec struct {
	Name        string
	Src         string
	Dst         string
	Credentials map[string]string
}

type DataloaderMountError struct {
	Dataloader string
	Stage      string
	Err        error
	Hint       string
}

func (e *DataloaderMountError) Error() string {
	if e == nil {
		return "<nil>"
	}

	var b strings.Builder
	fmt.Fprintf(&b, "dataloader %q: %s failed", e.Dataloader, e.Stage)

	if e.Err != nil {
		fmt.Fprintf(&b, ": %v", e.Err)
	}

	if e.Hint != "" {
		fmt.Fprintf(&b, " (hint: %s)", e.Hint)
	}

	return b.String()
}

func (e *DataloaderMountError) Unwrap() error {
	if e == nil {
		return nil
	}

	return e.Err
}
