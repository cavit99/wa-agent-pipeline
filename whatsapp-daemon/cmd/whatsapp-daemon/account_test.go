package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIsolatedAccountLease(t *testing.T) {
	tmp, err := os.MkdirTemp("/tmp", "wa-lease-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(tmp) })
	root, err := filepath.EvalSymlinks(tmp)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := lockAccountRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := lockAccountRoot(root); err == nil {
		other.Close()
		t.Error("a second owner acquired the account")
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	lease, err = lockAccountRoot(root)
	if err != nil {
		t.Fatal("restart could not reacquire account", err)
	}
	lease.Close()
	if err := os.Symlink("collector.lock", filepath.Join(root, "auth.sqlite")); err != nil {
		t.Fatal(err)
	}
	if unsafe, err := lockAccountRoot(root); err == nil {
		unsafe.Close()
		t.Fatal("collector accepted a symlinked auth store")
	}
}
