package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestGroupMetadataScopeIsIndependentPrivateAndHotRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "groups.json")
	before := []byte(`{"enabled":true,"groups":[{"jid":"120@g.us","label":"capture","tenants":["family"]}]}`)
	if err := os.WriteFile(path, before, 0600); err != nil {
		t.Fatal(err)
	}
	m, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.GroupMetadataScope(); err == nil {
		t.Fatal("metadata scope must default disabled")
	}
	withScope := []byte(`{"enabled":true,"group_metadata_jids":["121@g.us","122-123@g.us"],"groups":[{"jid":"120@g.us","label":"capture","tenants":["family"]}]}`)
	if err := os.WriteFile(path, withScope, 0600); err != nil {
		t.Fatal(err)
	}
	got, hash, err := m.GroupMetadataScope()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []string{"121@g.us", "122-123@g.us"}) || len(hash) != 64 {
		t.Fatalf("wrong metadata scope: %v %q", got, hash)
	}
	if _, ok := m.Group("121@g.us"); ok {
		t.Fatal("metadata scope must not add capture permission")
	}
	if group, ok := m.Group("120@g.us"); !ok || !group.HasTenant("family") || group.HasTenant("main") {
		t.Fatal("capture tenant scope changed")
	}
	if err := os.WriteFile(path, before, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.GroupMetadataScope(); err == nil {
		t.Fatal("scope removal must apply without reload")
	}
}

func TestGroupMetadataScopeRefusesBroadOrUnprotectedConfig(t *testing.T) {
	for name, body := range map[string]string{
		"disabled":  `{"enabled":false,"group_metadata_jids":["121@g.us"]}`,
		"duplicate": `{"enabled":true,"group_metadata_jids":["121@g.us","121@g.us"]}`,
		"direct":    `{"enabled":true,"group_metadata_jids":["123@s.whatsapp.net"]}`,
		"wildcard":  `{"enabled":true,"group_metadata_jids":["*@g.us"]}`,
		"space":     `{"enabled":true,"group_metadata_jids":[" 121@g.us"]}`,
		"too many":  `{"enabled":true,"group_metadata_jids":["1@g.us","2@g.us","3@g.us","4@g.us","5@g.us","6@g.us"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "groups.json")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := (&Manager{path: path}).GroupMetadataScope(); err == nil {
				t.Fatal("broad scope accepted")
			}
		})
	}
	path := filepath.Join(t.TempDir(), "groups.json")
	data := []byte(`{"enabled":true,"group_metadata_jids":["121@g.us"]}`)
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := (&Manager{path: path}).GroupMetadataScope(); err == nil {
		t.Fatal("public config accepted")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	link := path + ".link"
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, _, err := (&Manager{path: link}).GroupMetadataScope(); err == nil {
		t.Fatal("symlink config accepted")
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(path, link); err != nil {
		t.Fatal(err)
	}
	if _, _, err := (&Manager{path: path}).GroupMetadataScope(); err == nil {
		t.Fatal("multiply linked config accepted")
	}
}
