//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
)

func applySysProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid:    true,
		Pdeathsig: syscall.SIGTERM,
	}
}

type bundleHandle struct{ dirFD int }

func openBundleHandle(artRoot, digest string) (*bundleHandle, error) {
	openDir := func(parentFD int, name string) (int, error) {
		flags := syscall.O_RDONLY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC | syscall.O_DIRECTORY
		var fd int
		var err error
		if parentFD < 0 {
			fd, err = syscall.Open(name, flags, 0)
		} else {
			fd, err = syscall.Openat(parentFD, name, flags, 0)
		}
		if err != nil {
			if errors.Is(err, syscall.ELOOP) {
				return -1, fmt.Errorf("symlink not allowed: %s", name)
			}
			return -1, err
		}
		return fd, nil
	}
	artFD, err := openDir(-1, artRoot)
	if err != nil {
		return nil, fmt.Errorf("artifact root invalid: %w", err)
	}
	defer syscall.Close(artFD)
	shaFD, err := openDir(artFD, "sha256")
	if err != nil {
		return nil, fmt.Errorf("artifact sha256 dir invalid: %w", err)
	}
	defer syscall.Close(shaFD)
	bFD, err := openDir(shaFD, digest)
	if err != nil {
		return nil, fmt.Errorf("bundle dir invalid: %w", err)
	}
	return &bundleHandle{dirFD: bFD}, nil
}

func (b *bundleHandle) Close() error {
	if b == nil || b.dirFD < 0 {
		return nil
	}
	fd := b.dirFD
	b.dirFD = -1
	return syscall.Close(fd)
}

func (b *bundleHandle) OpenRegularFile(name string) (*os.File, os.FileInfo, error) {
	fd, err := syscall.Openat(b.dirFD, name, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, nil, fmt.Errorf("symlink not allowed: %s", name)
		}
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("not a regular file: %s", name)
	}
	return f, info, nil
}
