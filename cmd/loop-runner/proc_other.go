//go:build !linux

package main

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

func applySysProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

type bundleHandle struct{}

// openBundleHandle fails closed on platforms lacking stdlib atomic descriptor-relative
// O_NOFOLLOW opens so intermediate directory symlink swaps cannot bypass §4.5.
func openBundleHandle(artRoot, digest string) (*bundleHandle, error) {
	return nil, errors.New("atomic descriptor-relative no-follow bundle verification requires Linux")
}

func (b *bundleHandle) Close() error { return nil }

func (b *bundleHandle) OpenRegularFile(name string) (*os.File, os.FileInfo, error) {
	return nil, nil, errors.New("atomic descriptor-relative no-follow bundle verification requires Linux")
}
