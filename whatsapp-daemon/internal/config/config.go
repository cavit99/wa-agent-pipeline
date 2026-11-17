package config

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"openclaw/whatsapp-daemon/internal/paths"
)

type Group struct {
	JID                 string   `json:"jid"`
	Label               string   `json:"label"`
	Tenants             []string `json:"tenants"`
	Purpose             string   `json:"purpose"`
	IngestText          bool     `json:"ingest_text"`
	IngestMediaMetadata bool     `json:"ingest_media_metadata"`
	CopyMedia           bool     `json:"copy_media"`
	IndexEmbeddings     bool     `json:"index_embeddings"`
	RetentionDays       *int     `json:"retention_days"`
	StartAt             string   `json:"start_at,omitempty"`
}

type fileConfig struct {
	Enabled bool       `json:"enabled"`
	Groups  []rawGroup `json:"groups"`
}

type rawGroup struct {
	JID                 string    `json:"jid"`
	Label               string    `json:"label"`
	Tenants             *[]string `json:"tenants"`
	Purpose             string    `json:"purpose"`
	IngestText          *bool     `json:"ingest_text"`
	IngestMediaMetadata *bool     `json:"ingest_media_metadata"`
	CopyMedia           *bool     `json:"copy_media"`
	IndexEmbeddings     *bool     `json:"index_embeddings"`
	RetentionDays       *int      `json:"retention_days"`
	StartAt             string    `json:"start_at"`
}

type Change struct {
	Added []Group
}

type Manager struct {
	scopedHash *[32]byte
	path       string
	mu         sync.RWMutex
	groups     map[string]Group
	modTime    time.Time
	subs       []chan Change
}

func New(path string) (*Manager, error) {
	m := &Manager{path: path, groups: map[string]Group{}}
	if err := m.Reload(); err != nil {
		return nil, err
	}
	return m, nil
}

// NewScoped accepts only group-scoped capture with explicit start times.
// Changing the file fences this process until it is restarted on the new policy.
func NewScoped(path string) (*Manager, error) {
	raw, err := readScopedPolicy(path)
	if err != nil {
		return nil, err
	}
	pin := sha256.Sum256(raw)
	groups, err := parseGroups(raw)
	if err != nil {
		return nil, err
	}
	m := &Manager{path: path, groups: make(map[string]Group, len(groups)), scopedHash: &pin}
	if !m.current() {
		return nil, fmt.Errorf("collector policy changed during startup")
	}
	if len(groups) == 0 || len(groups) > 100 {
		return nil, fmt.Errorf("isolated collector needs an explicit enabled group allowlist")
	}
	for _, group := range groups {
		if !strings.HasSuffix(group.JID, "@g.us") || len(group.Tenants) != 1 || group.Tenants[0] != "intake" || group.StartAt == "" {
			return nil, fmt.Errorf("isolated collector needs exact Intake group and start-time scope")
		}
		m.groups[group.JID] = group
	}
	return m, nil
}

// ScopedPolicy reports the immutable startup policy only while it is current.
func (m *Manager) ScopedPolicy() (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.scopedHash == nil || !m.current() {
		return "", false
	}
	return hex.EncodeToString(m.scopedHash[:]), true
}

func (m *Manager) current() bool {
	if m.scopedHash == nil {
		return true
	}
	raw, err := readScopedPolicy(m.path)
	return err == nil && sha256.Sum256(raw) == *m.scopedHash
}

func readScopedPolicy(path string) ([]byte, error) {
	const maxBytes = 256 * 1024
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err == nil && len(body) > maxBytes {
		return nil, fmt.Errorf("collector policy exceeds size limit")
	}
	return body, err
}

func Load(path string) ([]Group, time.Time, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, time.Time{}, err
	}
	groups, err := parseGroups(b)
	if err != nil {
		return nil, time.Time{}, err
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil, time.Time{}, err
	}
	return groups, st.ModTime(), nil
}

func parseGroups(b []byte) ([]Group, error) {
	var fc fileConfig
	if err := json.Unmarshal(b, &fc); err != nil {
		return nil, err
	}
	out := make([]Group, 0, len(fc.Groups))
	seenJID := map[string]bool{}
	seenLabel := map[string]bool{}
	if !fc.Enabled {
		fc.Groups = nil
	}
	for _, raw := range fc.Groups {
		jid := strings.TrimSpace(raw.JID)
		label := strings.TrimSpace(raw.Label)
		if jid == "" || label == "" {
			return nil, fmt.Errorf("every chat needs jid and label")
		}
		if !supportedChatJID(jid) {
			return nil, fmt.Errorf("refusing unsupported chat JID: %s", jid)
		}
		if seenJID[jid] {
			return nil, fmt.Errorf("duplicate chat jid: %s", jid)
		}
		if seenLabel[label] {
			return nil, fmt.Errorf("duplicate chat label: %s", label)
		}
		if raw.Tenants == nil {
			return nil, fmt.Errorf("chat %s: tenants must be set explicitly (e.g. [\"family\"])", jid)
		}
		tenants, err := normalizeTenants(*raw.Tenants)
		if err != nil {
			return nil, fmt.Errorf("chat %s tenants: %w", jid, err)
		}
		if raw.StartAt != "" {
			if _, err := time.Parse(time.RFC3339, raw.StartAt); err != nil {
				return nil, fmt.Errorf("chat %s: invalid start_at", jid)
			}
		}
		seenJID[jid] = true
		seenLabel[label] = true
		out = append(out, Group{
			JID:                 jid,
			Label:               label,
			Tenants:             tenants,
			Purpose:             raw.Purpose,
			IngestText:          boolDefault(raw.IngestText, true),
			IngestMediaMetadata: boolDefault(raw.IngestMediaMetadata, true),
			CopyMedia:           boolDefault(raw.CopyMedia, false),
			IndexEmbeddings:     boolDefault(raw.IndexEmbeddings, false),
			RetentionDays:       raw.RetentionDays,
			StartAt:             raw.StartAt,
		})
	}
	return out, nil
}

func (m *Manager) Reload() error {
	if m.scopedHash != nil {
		return fmt.Errorf("restart the isolated collector to select a new scope")
	}
	groups, mod, err := Load(m.path)
	if err != nil {
		return err
	}
	next := make(map[string]Group, len(groups))
	for _, g := range groups {
		next[g.JID] = g
	}
	m.mu.Lock()
	var added []Group
	changed := len(next) != len(m.groups)
	for jid, g := range next {
		old, ok := m.groups[jid]
		if !ok {
			added = append(added, g)
			changed = true
		} else if !sameGroup(old, g) {
			changed = true
		}
	}
	m.groups = next
	m.modTime = mod
	subs := append([]chan Change(nil), m.subs...)
	m.mu.Unlock()
	if changed {
		ch := Change{Added: added}
		for _, sub := range subs {
			select {
			case sub <- ch:
			default:
			}
		}
	}
	return nil
}

func (m *Manager) Watch(ctx context.Context, interval time.Duration, onError func(error)) {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			st, err := os.Stat(m.path)
			if err != nil {
				onError(err)
				continue
			}
			m.mu.RLock()
			changed := st.ModTime().After(m.modTime)
			m.mu.RUnlock()
			if changed {
				if err := m.Reload(); err != nil {
					onError(err)
				}
			}
		}
	}
}

func (m *Manager) Subscribe() <-chan Change {
	ch := make(chan Change, 4)
	m.mu.Lock()
	m.subs = append(m.subs, ch)
	m.mu.Unlock()
	return ch
}

func (m *Manager) IsAllowed(jid string) bool {
	_, ok := m.Group(jid)
	return ok
}

func (m *Manager) Group(jid string) (Group, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	g, ok := m.groups[jid]
	return g, ok && m.current()
}

// WithGroup holds the current policy through a short local commit. Network I/O
// must happen before this call; Reload waits until the commit completes.
func (m *Manager) WithGroup(jid string, fn func(Group, bool) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	g, ok := m.groups[jid]
	return fn(g, ok && m.current())
}

func (m *Manager) Groups() []Group {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Group, 0, len(m.groups))
	for _, g := range m.groups {
		out = append(out, g)
	}
	return out
}

func (m *Manager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.groups)
}

func DefaultPath(home string) string {
	return filepath.Join(paths.Root(home), "config", "whatsapp_groups.json")
}

func boolDefault(v *bool, fallback bool) bool {
	if v == nil {
		return fallback
	}
	return *v
}

func supportedChatJID(jid string) bool {
	parts := strings.Split(jid, "@")
	if len(parts) != 2 || parts[0] == "" {
		return false
	}
	switch parts[1] {
	case "g.us":
		return true
	case "s.whatsapp.net", "lid":
		for _, r := range parts[0] {
			if r < '0' || r > '9' {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func normalizeTenants(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, fmt.Errorf("must not be empty")
	}
	out := make([]string, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		tenant := strings.TrimSpace(value)
		if tenant == "" {
			return nil, fmt.Errorf("contains empty tenant")
		}
		if seen[tenant] {
			return nil, fmt.Errorf("duplicate tenant %q", tenant)
		}
		seen[tenant] = true
		out = append(out, tenant)
	}
	return out, nil
}

// AdmitsTimestamp applies the current native captured-history cutoff.
func (g Group) AdmitsTimestamp(ts int64) bool {
	if g.StartAt == "" {
		return true
	}
	start, err := time.Parse(time.RFC3339, g.StartAt)
	return err == nil && ts >= start.Unix()
}

func (g Group) HasTenant(tenant string) bool {
	for _, t := range g.Tenants {
		if t == tenant {
			return true
		}
	}
	return false
}

func sameGroup(a, b Group) bool {
	if a.JID != b.JID || a.Label != b.Label || a.Purpose != b.Purpose ||
		a.IngestText != b.IngestText || a.IngestMediaMetadata != b.IngestMediaMetadata ||
		a.CopyMedia != b.CopyMedia || a.IndexEmbeddings != b.IndexEmbeddings || a.StartAt != b.StartAt {
		return false
	}
	if !sameStrings(a.Tenants, b.Tenants) {
		return false
	}
	if a.RetentionDays == nil || b.RetentionDays == nil {
		return a.RetentionDays == nil && b.RetentionDays == nil
	}
	return *a.RetentionDays == *b.RetentionDays
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
