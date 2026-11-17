package writer

import (
	"path/filepath"
	"testing"
)

func TestAccountAndInterruptedHistorySurviveRestart(t *testing.T) {
	root := t.TempDir()
	file, media := filepath.Join(root, "messages.sqlite"), filepath.Join(root, "media")
	w, err := New(file, media)
	if err != nil {
		t.Fatal(err)
	}
	const account = "447700900001@s.whatsapp.net"
	if err := w.BindAccount(account); err != nil {
		t.Fatal(err)
	}
	id, err := w.BeginHistory("fixture-partial")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = New(file, media)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.BindAccount("447700900002@s.whatsapp.net"); err == nil {
		t.Fatal("a new account could take over the existing archive")
	}
	if err := w.BindAccount(account); err != nil {
		t.Fatal(err)
	}
	rows, err := w.db.Query("select status,finished_at from whatsapp_capture_history where id=?", id)
	if err != nil || len(rows) != 1 || rows[0]["status"] != "incomplete" || rows[0]["finished_at"] != nil {
		t.Fatal("interrupted history was lost or marked complete", rows, err)
	}
	next, err := w.BeginHistory("fixture-retained")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.FinishHistory(next, 5, 0, true); err != nil {
		t.Fatal(err)
	}
	rows, err = w.db.Query("select status,captured from whatsapp_capture_history where id=?", next)
	if err != nil || len(rows) != 1 || rows[0]["status"] != "retained" || rows[0]["captured"] != int64(5) {
		t.Fatal("completed history receipt was not retained", rows, err)
	}
}
