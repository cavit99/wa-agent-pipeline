package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const fixtureAccount = "447700900117@s.whatsapp.net"
const fixtureGroup = "1001@g.us"
const fixturePolicy = "scope"
const previousAuth = "previous credentials"

func TestPairRequiresSameAdministratorAndExplicitResume(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "auth.sqlite"), []byte(previousAuth), 0600); err != nil {
		t.Fatal(err)
	}
	var linked atomic.Bool
	var active atomic.Int32
	m, err := Open(root, fixtureAccount, fixtureGroup, fixturePolicy, func() bool { return true }, linked.Load)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	started := make(chan string, 2)
	scan := make(chan struct{})
	ready := make(chan error, 1)
	finished := make(chan error, 1)
	go func() {
		finished <- m.Run(ctx, func(ctx context.Context, file string, qr func(string, time.Duration) error, onReady func() error) error {
			if active.Add(1) != 1 {
				t.Error("more than one provider session started")
			}
			defer active.Add(-1)
			defer linked.Store(false)
			if qr == nil {
				linked.Store(true)
				started <- filepath.Base(file)
			} else {
				if err := os.WriteFile(file, []byte("new credentials"), 0600); err != nil {
					return err
				}
				if err := qr("synthetic pairing input", 30*time.Second); err != nil {
					return err
				}
				started <- filepath.Base(file)
				select {
				case <-scan:
				case <-ctx.Done():
					return ctx.Err()
				}
				err := onReady()
				linked.Store(err == nil)
				ready <- err
			}
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	defer func() {
		stop()
		if err := <-finished; !errors.Is(err, context.Canceled) {
			t.Errorf("manager shutdown: %v", err)
		}
	}()
	receive := func(want string) {
		t.Helper()
		select {
		case got := <-started:
			if got != want {
				t.Fatalf("selected %q, want %q", got, want)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("provider connection did not start")
		}
	}
	receive("auth.sqlite")
	status := fixtureRequest("status", 0, "", "attempt")
	pair := fixtureRequest("pair", 0, "attempt", "")
	view, err := m.Apply(pair)
	if err != nil || !view.Paused || view.Linked || view.AttemptID != "attempt" {
		t.Fatalf("pair: %+v %v", view, err)
	}
	receive("auth-attempt.sqlite")
	stored, _ := os.ReadFile(filepath.Join(root, StateName))
	if bytes.Contains(stored, []byte("synthetic pairing input")) || bytes.Contains(stored, []byte("qrPng")) {
		t.Fatal("pairing material reached disk")
	}
	view, err = m.Apply(status)
	if err != nil || len(view.QRPNG) < 8 || !bytes.Equal(view.QRPNG[:8], []byte{137, 80, 78, 71, 13, 10, 26, 10}) {
		t.Fatalf("same signed actor did not receive a PNG: %v", err)
	}
	for _, change := range []func(*Request){
		func(r *Request) { r.Actor.Subject = strings.Repeat("b", 64) },
		func(r *Request) { r.Actor.MembershipRevision++ },
		func(r *Request) { r.AttemptID = "other" },
	} {
		other := status
		change(&other)
		if got, err := m.Apply(other); err != nil || len(got.QRPNG) != 0 {
			t.Fatal("pairing material escaped the actor and attempt")
		}
	}
	captured := 0
	add := func() error { captured++; return nil }
	if err := m.WithCapture(add); err != nil || captured != 0 {
		t.Fatal("capture during pairing")
	}
	if _, err := m.Apply(fixtureRequest("resume", view.Revision, "premature", "")); err == nil {
		t.Fatal("resumed without verified link")
	}
	close(scan)
	select {
	case err = <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("provider link did not settle")
	}
	view, err = m.Apply(status)
	if err != nil || !view.Paused || !view.Linked || view.AttemptState != "linked" || len(view.QRPNG) != 0 {
		t.Fatalf("expected verified link with capture paused: %+v, %v", view, err)
	}
	resume := fixtureRequest("resume", view.Revision, "resume", "")
	if view, err = m.Apply(resume); err != nil || view.Paused {
		t.Fatalf("explicit resume failed: %+v %v", view, err)
	}
	if again, err := m.Apply(resume); err != nil || again.Revision != view.Revision {
		t.Fatalf("resume was not idempotent: %+v %v", again, err)
	}
	if err := m.WithCapture(add); err != nil || captured != 1 {
		t.Fatal("capture did not resume")
	}
	old, err := os.ReadFile(filepath.Join(root, "auth.sqlite"))
	if err != nil || string(old) != previousAuth {
		t.Fatal("previous credentials were changed")
	}
}

func TestRestartOfPendingPairKeepsPreviousAuthAndPause(t *testing.T) {
	root := t.TempDir()
	current := func() bool { return true }
	m, err := Open(root, fixtureAccount, fixtureGroup, fixturePolicy, current, current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(fixtureRequest("pair", 0, "attempt", "")); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root, fixtureAccount, fixtureGroup, fixturePolicy, current, current)
	if err != nil {
		t.Fatal(err)
	}
	view, err := reopened.Apply(fixtureRequest("status", 0, "", "attempt"))
	if err != nil || view.AttemptState != "interrupted" || !view.Paused || len(view.QRPNG) != 0 ||
		reopened.state.AuthFile != "auth.sqlite" {
		t.Fatalf("interrupted pair did not retain previous auth and pause: %+v %v", view, err)
	}
}

func TestCancelReplayIsBoundToExactAttempt(t *testing.T) {
	current := func() bool { return true }
	m, err := Open(t.TempDir(), fixtureAccount, fixtureGroup, fixturePolicy, current, current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Apply(fixtureRequest("pair", 0, "attempt", "")); err != nil {
		t.Fatal(err)
	}
	cancel := fixtureRequest("cancel", 1, "cancel-op", "attempt")
	if v, err := m.Apply(cancel); err != nil || !v.Paused || v.AttemptState != "cancelled" {
		t.Fatalf("cancel failed: %+v %v", v, err)
	}
	if _, err = m.Apply(cancel); err != nil {
		t.Fatal(err)
	}
	cancel.AttemptID = "different"
	if _, err = m.Apply(cancel); err == nil {
		t.Fatal("cancel replay accepted a different attempt")
	}
}

func fixtureRequest(action string, revision int64, id, attempt string) Request {
	return Request{Action: action, Account: fixtureAccount, Group: fixtureGroup, PolicySHA256: fixturePolicy,
		ExpectedRevision: revision, OperationID: id, AttemptID: attempt,
		Actor: Actor{Subject: strings.Repeat("a", 64), MembershipRevision: 1, ExpiresAt: time.Now().Add(20 * time.Second).UnixMilli()}}
}
