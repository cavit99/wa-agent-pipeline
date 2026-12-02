package control

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"openclaw/whatsapp-daemon/internal/config"
	"openclaw/whatsapp-daemon/internal/listener"
	"openclaw/whatsapp-daemon/internal/writer"
)

func TestTenantWatchIncludesSharedChatsAndFiltersNoise(t *testing.T) {
	const family, shared, other = "120@g.us", "200@g.us", "300@g.us"
	s := &Server{Changes: &Changes{}, Config: controlConfigFor(t, `{"enabled":true,"groups":[
		{"jid":"200@g.us","label":"shared","tenants":["family","family-school"]},
		{"jid":"300@g.us","label":"other","tenants":["main"]},
		{"jid":"120@g.us","label":"family","tenants":["family"]}
	]}`)}
	familyEvents := openChangeWatch(t, s, Request{Op: OpWatchTenant, Tenant: "family"})
	requireChangeEvent(t, familyEvents, "ready", family, shared)
	schoolEvents := openChangeWatch(t, s, Request{Op: OpWatchTenant, Tenant: "family-school"})
	requireChangeEvent(t, schoolEvents, "ready", shared)
	legacyEvents := openChangeWatch(t, s, Request{Op: OpWatch, Tenant: "family", ChatJID: family})
	requireChangeEvent(t, legacyEvents, "ready", family)

	handler := &listener.Handler{Config: s.Config, Store: changeTestStore{}, OnChange: s.Changes.NotifyChange}
	for _, msg := range []writer.Event{
		{ChatJID: family, MessageType: "reaction"},
		{ChatJID: family, MessageType: "text", FromMe: true},
		{ChatJID: family, MessageType: "sticker"},
		{ChatJID: family, MessageType: "system"},
		{ChatJID: family, MessageType: "group_event"},
		{ChatJID: family, MessageType: "type_46"},
		{ChatJID: family, MessageType: "type_66"},
		{ChatJID: family, MessageType: "ptt"},
		{ChatJID: other, MessageType: "text"},
		{ChatJID: shared, MessageType: "poll"},
		{ChatJID: shared, MessageType: "image"},
		{ChatJID: family, MessageType: "text"},
	} {
		if accepted, err := handler.Handle(context.Background(), msg); !accepted || err != nil {
			t.Fatalf("commit %+v: accepted=%t, err=%v", msg, accepted, err)
		}
		switch msg.ChatJID {
		case family:
			requireChangeEvent(t, legacyEvents, "changed", family)
		case shared:
			requireChangeEvent(t, schoolEvents, "changed", shared)
			requireChangeEvent(t, familyEvents, "changed", shared)
		}
	}
	requireChangeEvent(t, familyEvents, "changed", family)
}

func TestTenantWatchRejectsMissingAndUnknownTenants(t *testing.T) {
	s := &Server{Changes: &Changes{}, Config: controlConfigFor(t, `{"enabled":true,"groups":[
		{"jid":"120@g.us","label":"family","tenants":["family"]}
	]}`)}
	for _, tenant := range []string{"", "unknown"} {
		dec := openChangeWatch(t, s, Request{Op: OpWatchTenant, Tenant: tenant})
		var event Event
		if err := dec.Decode(&event); err != nil || event.Event != EventDone || event.Verdict != VerdictError || event.Reason == "" {
			t.Fatalf("tenant %q: expected rejection, got %+v, %v", tenant, event, err)
		}
	}
}

func TestTenantWatchChecksReloadedMembership(t *testing.T) {
	path := filepath.Join(t.TempDir(), "groups.json")
	writeConfig := func(groups string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(`{"enabled":true,"groups":`+groups+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig(`[
		{"jid":"keep@g.us","label":"keep","tenants":["family"]},
		{"jid":"remove@g.us","label":"remove","tenants":["family","main"]}
	]`)
	cfg, err := config.New(path)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Changes: &Changes{}, Config: cfg}
	dec := openChangeWatch(t, s, Request{Op: OpWatchTenant, Tenant: "family"})
	requireChangeEvent(t, dec, "ready", "keep@g.us", "remove@g.us")
	s.Changes.Notify("keep@g.us") // net.Pipe blocks this write until we read it.
	s.Changes.Notify("remove@g.us")
	writeConfig(`[
		{"jid":"keep@g.us","label":"keep","tenants":["family"]},
		{"jid":"remove@g.us","label":"remove","tenants":["main"]},
		{"jid":"add@g.us","label":"add","tenants":["family","main"]}
	]`)
	if err := cfg.Reload(); err != nil {
		t.Fatal(err)
	}
	s.Changes.Notify("remove@g.us")
	s.Changes.Notify("add@g.us")
	requireChangeEvent(t, dec, "changed", "keep@g.us")
	requireChangeEvent(t, dec, "changed", "add@g.us")
}

func openChangeWatch(t *testing.T, s *Server, req Request) *json.Decoder {
	t.Helper()
	a, b := net.Pipe()
	_ = b.SetDeadline(time.Now().Add(time.Second))
	done := make(chan struct{})
	go func() { s.handleConn(context.Background(), a); close(done) }()
	t.Cleanup(func() {
		_ = b.Close()
		<-done
	})
	if err := json.NewEncoder(b).Encode(req); err != nil {
		t.Fatal(err)
	}
	return json.NewDecoder(b)
}

func requireChangeEvent(t *testing.T, dec *json.Decoder, eventName string, chats ...string) {
	t.Helper()
	var event Event
	if err := dec.Decode(&event); err != nil || event.Event != eventName || !slices.Equal(event.Chats, chats) {
		t.Fatalf("want %s for %v, got %+v, %v", eventName, chats, event, err)
	}
}

type changeTestStore struct{}

func (changeTestStore) Write(context.Context, writer.Event) (writer.Result, error) {
	return writer.Result{Inserted: true}, nil
}
