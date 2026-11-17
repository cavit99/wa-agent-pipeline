package config

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"syscall"
)

var metadataGroupJID = regexp.MustCompile(`^[0-9]+(?:-[0-9]+)?@g\.us$`)

// GroupMetadataScope is an independent, optional operator scope. It does not
// add capture groups, tenants, members, senders or native reply permissions.
// Hot reads make scope removal effective before a pending result is returned.
func (m *Manager) GroupMetadataScope() ([]string, string, error) {
	f, err := os.Open(m.path)
	if err != nil {
		return nil, "", fmt.Errorf("group metadata scope unavailable")
	}
	defer f.Close()
	before, err := f.Stat()
	if err != nil {
		return nil, "", fmt.Errorf("group metadata scope unavailable")
	}
	link, err := os.Lstat(m.path)
	owner, ok := before.Sys().(*syscall.Stat_t)
	if err != nil || !ok || !before.Mode().IsRegular() || link.Mode()&os.ModeSymlink != 0 || !os.SameFile(before, link) ||
		owner.Uid != uint32(os.Geteuid()) || owner.Nlink != 1 || before.Mode().Perm()&0o077 != 0 || before.Size() > 65536 {
		return nil, "", fmt.Errorf("private operator metadata scope required")
	}
	data, err := io.ReadAll(io.LimitReader(f, 65537))
	after, statErr := f.Stat()
	current, pathErr := os.Lstat(m.path)
	if err != nil || statErr != nil || pathErr != nil || len(data) > 65536 || !os.SameFile(before, after) || !os.SameFile(before, current) ||
		before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return nil, "", fmt.Errorf("operator metadata scope changed")
	}
	var value struct {
		Enabled bool     `json:"enabled"`
		JIDs    []string `json:"group_metadata_jids"`
	}
	if json.Unmarshal(data, &value) != nil || !value.Enabled || len(value.JIDs) < 1 || len(value.JIDs) > 5 {
		return nil, "", fmt.Errorf("group metadata scope disabled or invalid")
	}
	seen := map[string]bool{}
	for _, jid := range value.JIDs {
		if len(jid) > 128 || !metadataGroupJID.MatchString(jid) || seen[jid] {
			return nil, "", fmt.Errorf("group metadata scope requires unique canonical groups")
		}
		seen[jid] = true
	}
	return value.JIDs, fmt.Sprintf("%x", sha256.Sum256(data)), nil
}
