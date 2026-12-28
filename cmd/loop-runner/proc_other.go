//go:build !linux

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
)

func applySysProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

type bundleHandle struct{ root *os.Root }

func openBundleHandle(artRoot, digest string) (*bundleHandle, error) {
	if info, err := os.Lstat(artRoot); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("artifact root invalid: %v", err)
	}
	r, err := os.OpenRoot(artRoot)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if info, err := r.Lstat("sha256"); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("artifact sha256 dir invalid: %v", err)
	}
	sr, err := r.OpenRoot("sha256")
	if err != nil {
		return nil, err
	}
	defer sr.Close()
	if info, err := sr.Lstat(digest); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("bundle dir invalid: %v", err)
	}
	br, err := sr.OpenRoot(digest)
	if err != nil {
		return nil, err
	}
	return &bundleHandle{root: br}, nil
}

func (b *bundleHandle) Close() error {
	if b == nil || b.root == nil {
		return nil
	}
	return b.root.Close()
}

func (b *bundleHandle) OpenRegularFile(name string) (*os.File, os.FileInfo, error) {
	lst, err := b.root.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if lst.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("symlink not allowed: %s", name)
	}
	if !lst.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("not a regular file: %s", name)
	}
	f, err := b.root.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(lst, info) {
		_ = f.Close()
		return nil, nil, errors.New("file changed or non-regular on open")
	}
	return f, info, nil
}
