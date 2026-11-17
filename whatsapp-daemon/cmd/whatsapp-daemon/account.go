package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// An isolated account uses fixed relative paths and holds this lease for the
// entire command, including pairing. An existing legacy root is never adopted.
func lockAccountRoot(root string) (*os.File, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, errors.New("an absolute, canonical account root is required")
	}
	if len(filepath.Join(root, "collector.sock")) > 100 {
		return nil, errors.New("the account root is too long for its local socket")
	}
	exact, err := filepath.EvalSymlinks(root)
	if err != nil || exact != root {
		return nil, errors.New("the account root must already exist and contain no symlinks")
	}
	st, err := os.Lstat(root)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0700 || int(st.Sys().(*syscall.Stat_t).Uid) != os.Getuid() {
		return nil, errors.New("the account root must be a private directory owned by the collector user")
	}
	path := filepath.Join(root, "collector.lock")
	fd, err := syscall.Open(path, syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	lock := os.NewFile(uintptr(fd), path)
	if err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("the collector account already has a running owner: %w", err)
	}
	if err = checkAccountFiles(root); err != nil {
		lock.Close()
		return nil, err
	}
	return lock, nil
}

func checkAccountFiles(root string) error {
	for _, name := range []string{"collector.lock", "groups.json", "auth.sqlite", "auth.sqlite-wal", "auth.sqlite-shm", "auth.sqlite-journal", "messages.sqlite", "messages.sqlite-wal", "messages.sqlite-shm", "messages.sqlite-journal", "collector.log", "health.json", "health.json.tmp", "media"} {
		st, err := os.Lstat(filepath.Join(root, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		owner, ok := st.Sys().(*syscall.Stat_t)
		if ok && int(owner.Uid) == os.Getuid() {
			if name == "media" && st.IsDir() && st.Mode().Perm() == 0700 {
				continue
			}
			if name != "media" && st.Mode().IsRegular() && st.Mode().Perm() == 0600 && owner.Nlink == 1 {
				continue
			}
		}
		return fmt.Errorf("unsafe collector account path %s", name)
	}
	return nil
}
