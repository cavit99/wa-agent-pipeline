package writer

import (
	"context"
	"errors"
	"openclaw/whatsapp-daemon/internal/config"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func mediaEvent() Event {
	return Event{ChatJID: "120@g.us", ChatLabel: "test", MsgID: "media", SenderJID: "447@s.whatsapp.net", Timestamp: 1714470000, Text: "A caption", MessageType: "image", MediaType: "image", MediaExt: ".jpg", MediaRequest: []byte("fixture-key-and-hash")}
}

func TestMediaWorkCommitsWithTextAndSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "messages.db")
	w, err := New(path, filepath.Join(dir, "media"))
	if err != nil {
		t.Fatal(err)
	}
	if err = w.EnsureGroups(ctx, []config.Group{{JID: "120@g.us", Label: "test"}}); err != nil {
		t.Fatal(err)
	}
	res, err := w.Write(ctx, mediaEvent())
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := w.db.Query("select text,media_hydration_status,media_local_path from whatsapp_messages where id=?", res.ID)
	if len(rows) != 1 || rows[0]["text"] != "A caption" || rows[0]["media_hydration_status"] != "pending" || rows[0]["media_local_path"] != nil {
		t.Fatalf("message not retained before hydration: %#v", rows)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = New(path, filepath.Join(dir, "media"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	jobs, err := w.PendingMedia(ctx)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("lost durable media work: %v %#v", err, jobs)
	}
	changed, err := w.CompleteMedia(ctx, jobs[0], []byte("bytes"))
	if err != nil || !changed {
		t.Fatal(changed, err)
	}
	rows, _ = w.db.Query("select text,media_hydration_status,media_local_path from whatsapp_messages where id=?", res.ID)
	if rows[0]["text"] != "A caption" || rows[0]["media_hydration_status"] != "ok" {
		t.Fatal(rows)
	}
	if body, err := os.ReadFile(rows[0]["media_local_path"].(string)); err != nil || string(body) != "bytes" {
		t.Fatal(string(body), err)
	}
	if _, err = w.Write(ctx, mediaEvent()); err != nil {
		t.Fatal(err)
	}
	jobs, err = w.PendingMedia(ctx)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("duplicate requeued completed work: %#v %v", jobs, err)
	}
}

func TestMediaWorkCannotAttachStaleBytesOrSurviveTextOnlyEdit(t *testing.T) {
	w := newTestWriter(t)
	ctx := context.Background()
	ev := mediaEvent()
	res, err := w.Write(ctx, ev)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := w.PendingMedia(ctx)
	ev.MediaRequest = []byte("edited-attachment")
	ev.Text = "New caption"
	if _, err = w.Write(ctx, ev); err != nil {
		t.Fatal(err)
	}
	if changed, err := w.CompleteMedia(ctx, first[0], []byte("old bytes")); err != nil || changed {
		t.Fatalf("stale work committed: %v %v", changed, err)
	}
	jobs, _ := w.PendingMedia(ctx)
	if len(jobs) != 1 || jobs[0].Version == first[0].Version {
		t.Fatal(jobs)
	}
	if _, err = w.CompleteMedia(ctx, jobs[0], []byte("new bytes")); err != nil {
		t.Fatal(err)
	}
	ev.MediaRequest = nil
	ev.MessageType = "text"
	ev.MediaType = ""
	ev.Text = "Text-only correction"
	if _, err = w.Write(ctx, ev); err != nil {
		t.Fatal(err)
	}
	rows, _ := w.db.Query("select text,media_local_path,media_request_version from whatsapp_messages where id=?", res.ID)
	if rows[0]["text"] != ev.Text || rows[0]["media_local_path"] != nil || rows[0]["media_request_version"] != nil {
		t.Fatalf("text-only edit retained stale attachment: %#v", rows)
	}
}

func TestMediaWorkRollbackIsAtomicAndRetryRetainsGeneration(t *testing.T) {
	w := newTestWriter(t)
	ctx := context.Background()
	if err := w.db.ExecScript("create trigger reject_media before insert on whatsapp_media_work begin select raise(abort,'injected queue failure'); end;"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(ctx, mediaEvent()); err == nil {
		t.Fatal("failed queue commit accepted")
	}
	rows, _ := w.db.Query("select id from whatsapp_messages")
	if len(rows) != 0 {
		t.Fatal("partial canonical commit", rows)
	}
	if err := w.db.ExecScript("drop trigger reject_media"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(ctx, mediaEvent()); err != nil {
		t.Fatal(err)
	}
	jobs, _ := w.PendingMedia(ctx)
	job := jobs[0]
	if changed, err := w.DeferMedia(ctx, job, "failed", false); err != nil || !changed {
		t.Fatal(changed, err)
	}
	if jobs, _ = w.PendingMedia(ctx); len(jobs) != 0 {
		t.Fatal("retry backoff ignored")
	}
	w.now = func() time.Time { return time.Unix(1714470031, 0) }
	jobs, _ = w.PendingMedia(ctx)
	if len(jobs) != 1 || jobs[0].Attempts != 1 {
		t.Fatal(jobs)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := w.CompleteMedia(canceled, jobs[0], []byte("bytes")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if changed, err := w.DeferMedia(ctx, jobs[0], "failed: expired", true); err != nil || !changed {
		t.Fatal(changed, err)
	}
	if _, err := w.Write(ctx, mediaEvent()); err != nil {
		t.Fatal(err)
	}
	jobs, _ = w.PendingMedia(ctx)
	if len(jobs) != 0 {
		t.Fatal("duplicate restarted terminal request")
	}
}

func TestLegacyCompletedMediaIsNotReplayedOnDuplicate(t *testing.T) {
	w := newTestWriter(t)
	ctx := context.Background()
	ev := mediaEvent()
	ev.MediaRequest = nil
	ev.MediaBytes = []byte("legacy")
	res, err := w.Write(ctx, ev)
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := w.db.Query("select media_local_path,media_request_version from whatsapp_messages where id=?", res.ID)
	oldPath := rows[0]["media_local_path"]
	ev.MediaBytes = nil
	ev.MediaRequest = []byte("new descriptor on duplicate")
	if res, err = w.Write(ctx, ev); err != nil || res.Updated {
		t.Fatal("legacy attachment replayed", res, err)
	}
	rows, _ = w.db.Query("select media_local_path,media_request_version from whatsapp_messages where id=?", res.ID)
	if rows[0]["media_local_path"] != oldPath || rows[0]["media_request_version"] != nil {
		t.Fatal(rows)
	}
	if jobs, _ := w.PendingMedia(ctx); len(jobs) != 0 {
		t.Fatal("legacy requeued", jobs)
	}
}
func TestMediaURLRefreshPreservesIdentityAndCompletedReceipt(t *testing.T) {
	w := newTestWriter(t)
	ctx := context.Background()
	ev := mediaEvent()
	ev.MediaDigest = []byte("content-sha")
	if _, err := w.Write(ctx, ev); err != nil {
		t.Fatal(err)
	}
	jobs, _ := w.PendingMedia(ctx)
	original := jobs[0]
	ev.MediaRequest = []byte("same-content-new-url")
	if res, err := w.Write(ctx, ev); err != nil || res.Updated {
		t.Fatal("url refresh changed source", res, err)
	}
	jobs, _ = w.PendingMedia(ctx)
	if len(jobs) != 1 || jobs[0].Version != original.Version || string(jobs[0].Request) != "same-content-new-url" {
		t.Fatal(jobs)
	}
	if changed, err := w.DeferMedia(ctx, original, "failed: expired", true); err != nil || changed {
		t.Fatal("old failure retired refreshed request", changed, err)
	}
	if _, err := w.CompleteMedia(ctx, jobs[0], []byte("bytes")); err != nil {
		t.Fatal(err)
	}
	ev.MediaRequest = []byte("same-content-third-url")
	if res, err := w.Write(ctx, ev); err != nil || res.Updated {
		t.Fatal("completed receipt changed", res, err)
	}
	if jobs, _ = w.PendingMedia(ctx); len(jobs) != 0 {
		t.Fatal("completed media requeued")
	}
	ev.MediaDigest = []byte("edited-content-sha")
	if res, err := w.Write(ctx, ev); err != nil || !res.Updated {
		t.Fatal("changed bytes lost", res, err)
	}
	jobs, _ = w.PendingMedia(ctx)
	if len(jobs) != 1 || jobs[0].Version == original.Version {
		t.Fatal(jobs)
	}
}
