package listener

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"openclaw/whatsapp-daemon/internal/config"
	"openclaw/whatsapp-daemon/internal/writer"
)

type fakeStore struct {
	calls int
	last  writer.Event
}

func (f *fakeStore) Write(_ context.Context, ev writer.Event) (writer.Result, error) {
	f.calls++
	f.last = ev
	return writer.Result{ID: "id", Inserted: true}, nil
}

func TestHandlerDropsDisallowedChats(t *testing.T) {
	cfg := managerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"allowed","tenants":["family"]}]}`)
	store := &fakeStore{}
	h := &Handler{Config: cfg, Store: store}
	accepted, err := h.Handle(context.Background(), writer.Event{ChatJID: "999@g.us", MsgID: "A", Timestamp: 1, Text: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	if accepted || store.calls != 0 {
		t.Fatalf("disallowed message was written")
	}
}

func TestCutoffRefusesOldOriginalBeforeMediaOrPersistence(t *testing.T) {
	cfg := managerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"office","tenants":["main"],"copy_media":true,"start_at":"2026-11-09T00:00:00Z"}]}`)
	store := &fakeStore{}
	h := &Handler{Config: cfg, Store: store}
	start, _ := time.Parse(time.RFC3339, "2026-11-09T00:00:00Z")
	old := writer.Event{ChatJID: "120@g.us", MsgID: "old", Timestamp: start.Unix() - 1, Text: "older original", MediaBytes: []byte("old media")}
	if _, _, ok := h.ApplyPolicy(old); ok {
		t.Fatal("older source admitted for media processing")
	}
	if accepted, err := h.Handle(context.Background(), old); err != nil || accepted || store.calls != 0 {
		t.Fatal("older source persisted")
	}
	old.Timestamp = start.Unix()
	old.MsgID = "recent"
	if accepted, err := h.Handle(context.Background(), old); err != nil || !accepted || store.calls != 1 {
		t.Fatal("cutoff source not retained")
	}
}

func TestHandlerAppliesGroupPolicyBeforeWriting(t *testing.T) {
	cfg := managerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"allowed","tenants":["family"],"ingest_text":false,"ingest_media_metadata":false,"copy_media":false}]}`)
	store := &fakeStore{}
	h := &Handler{Config: cfg, Store: store}
	accepted, err := h.Handle(context.Background(), writer.Event{
		ChatJID: "120@g.us", MsgID: "A", Timestamp: 1, Text: "do not store",
		MediaType: "image", MediaTitle: "x.jpg", MediaPath: "/tmp/x", MediaURL: "https://example.invalid/x", MediaSize: 99,
		MediaBytes: []byte("body"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !accepted || store.calls != 1 {
		t.Fatalf("allowed message not written")
	}
	if store.last.ChatLabel != "allowed" || store.last.Text != "" || store.last.MediaType != "" || store.last.MediaTitle != "" || store.last.MediaSize != 0 || store.last.MediaBytes != nil {
		t.Fatalf("policy not applied: %#v", store.last)
	}
}

func TestWakeFollowsCommittedSelectedWrite(t *testing.T) {
	cfg := managerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"work","tenants":["main"]}]}`)
	store := &fakeStore{}
	calls := 0
	h := &Handler{Config: cfg, Store: store, OnCommitted: func(jid string) {
		if store.calls != 1 || jid != "120@g.us" {
			t.Fatal("wake before commit or for wrong chat")
		}
		calls++
	}}
	_, _ = h.Handle(context.Background(), writer.Event{ChatJID: "other@g.us"})
	if calls != 0 {
		t.Fatal("disallowed event signalled")
	}
	_, _ = h.Handle(context.Background(), writer.Event{ChatJID: "120@g.us", MsgID: "one"})
	if calls != 1 {
		t.Fatal("committed event not signalled")
	}
}

func managerFor(t *testing.T, body string) *config.Manager {
	t.Helper()
	path := filepath.Join(t.TempDir(), "groups.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.New(path)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}
