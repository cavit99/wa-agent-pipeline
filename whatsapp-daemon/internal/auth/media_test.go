package auth

import (
	"context"
	"errors"
	"fmt"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"openclaw/whatsapp-daemon/internal/config"
	"openclaw/whatsapp-daemon/internal/listener"
	"openclaw/whatsapp-daemon/internal/writer"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type blockedMedia struct {
	started, release chan struct{}
	once             sync.Once
}

func (b *blockedMedia) Download(ctx context.Context, _ whatsmeow.DownloadableMessage) ([]byte, error) {
	b.once.Do(func() { close(b.started) })
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.release:
		return []byte("image"), nil
	}
}
func testLiveMessage(id string, media bool) *events.Message {
	msg := &waE2E.Message{Conversation: proto.String("A fragment")}
	if media {
		msg = &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("A private caption"), URL: proto.String("https://example.invalid/media"), DirectPath: proto.String("/key"), MediaKey: []byte("secret-media-key"), FileSHA256: []byte("hash"), FileEncSHA256: []byte("encrypted-hash")}}
	}
	return &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: types.NewJID("120", "g.us"), Sender: types.NewJID("447", "s.whatsapp.net")}, ID: types.MessageID(id), Timestamp: time.Unix(1714470000, 0)}, Message: msg}
}

func TestSlowMediaDoesNotBlockBurstPersistenceAndRequestHonorsPolicy(t *testing.T) {
	cfg := authManagerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"test","tenants":["family"],"copy_media":true,"ingest_text":false}]}`)
	store, err := writer.New(filepath.Join(t.TempDir(), "messages.db"), filepath.Join(t.TempDir(), "media"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.EnsureGroups(context.Background(), cfg.Groups()); err != nil {
		t.Fatal(err)
	}
	h := &listener.Handler{Config: cfg, Store: store}
	opts := Options{Config: cfg, Handler: h}
	first := handleMessageFrom(context.Background(), nil, opts, testLiveMessage("image", true), messageSourceLive)
	if first.Err != nil {
		t.Fatal(first.Err)
	}
	jobs, err := store.PendingMedia(context.Background())
	if err != nil || len(jobs) != 1 {
		t.Fatal(err, jobs)
	}
	if jobs[0].Event.Text != "" {
		t.Fatal("disabled text retained in queue")
	}
	request := &waE2E.Message{}
	if err = proto.Unmarshal(jobs[0].Request, request); err != nil {
		t.Fatal(err)
	}
	if string(request.GetImageMessage().GetMediaKey()) != "secret-media-key" || request.GetImageMessage().GetURL() == "" {
		t.Fatal("download fields missing")
	}
	if request.GetImageMessage().GetCaption() != "" {
		t.Fatal("caption bypassed policy in durable request")
	}
	client := &blockedMedia{started: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- hydrateMedia(ctx, client, opts, store, jobs[0]) }()
	<-client.started
	for n := 0; n < 512; n++ {
		out := handleMessageFrom(context.Background(), nil, opts, testLiveMessage(fmt.Sprint(n), false), messageSourceLive)
		if out.Err != nil || !out.Accepted {
			t.Fatal("burst write failed", n, out)
		}
	}
	if pending, err := store.PendingMedia(context.Background()); err != nil || len(pending) != 1 {
		t.Fatal("blocked media was lost", err, pending)
	}
	close(client.release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if pending, err := store.PendingMedia(context.Background()); err != nil || len(pending) != 0 {
		t.Fatal(err, pending)
	}
}

func TestCanceledHydrationRemainsRecoverable(t *testing.T) {
	cfg := authManagerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"test","tenants":["family"],"copy_media":true}]}`)
	store, err := writer.New(filepath.Join(t.TempDir(), "messages.db"), filepath.Join(t.TempDir(), "media"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.EnsureGroups(context.Background(), cfg.Groups())
	opts := Options{Config: cfg, Handler: &listener.Handler{Config: cfg, Store: store}}
	if out := handleMessageFrom(context.Background(), nil, opts, testLiveMessage("image", true), messageSourceLive); out.Err != nil {
		t.Fatal(out.Err)
	}
	jobs, _ := store.PendingMedia(context.Background())
	client := &blockedMedia{started: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- hydrateMedia(ctx, client, opts, store, jobs[0]) }()
	<-client.started
	cancel()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if pending, err := store.PendingMedia(context.Background()); err != nil || len(pending) != 1 {
		t.Fatal("shutdown lost pending hydration", err, pending)
	}
}

func TestMediaCommitSignalDistinguishesHydrationFromRetry(t *testing.T) {
	ctx := context.Background()
	cfg := authManagerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"test","tenants":["family"],"copy_media":true}]}`)
	ev, media := normalizeMessage(testLiveMessage("image", true))
	request, err := downloadRequest(media)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		downloadErr error
		fromMe      bool
		noiseOnly   bool
	}{
		{name: "hydrated"},
		{name: "deferred", downloadErr: errors.New("download interrupted"), noiseOnly: true},
		{name: "own media", fromMe: true, noiseOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var signals []listener.ChangeSignal
			var legacy []string
			handler := &listener.Handler{
				OnChange:    func(signal listener.ChangeSignal) { signals = append(signals, signal) },
				OnCommitted: func(jid string) { legacy = append(legacy, jid) },
			}
			client := mediaDownloadFunc(func(context.Context, whatsmeow.DownloadableMessage) ([]byte, error) {
				return []byte("media"), tc.downloadErr
			})
			event := ev
			event.FromMe = tc.fromMe
			job := writer.MediaWork{Event: event, Request: request}
			if err := hydrateMedia(ctx, client, Options{Config: cfg, Handler: handler}, mediaSignalStore{}, job); err != nil {
				t.Fatal(err)
			}
			want := listener.ChangeSignal{ChatJID: event.ChatJID, NoiseOnly: tc.noiseOnly}
			if len(signals) != 1 || signals[0] != want || len(legacy) != 1 || legacy[0] != event.ChatJID {
				t.Fatalf("want %+v and legacy wake, got %+v and %v", want, signals, legacy)
			}
		})
	}
}

type mediaDownloadFunc func(context.Context, whatsmeow.DownloadableMessage) ([]byte, error)

func (f mediaDownloadFunc) Download(ctx context.Context, media whatsmeow.DownloadableMessage) ([]byte, error) {
	return f(ctx, media)
}

type mediaSignalStore struct{}

func (mediaSignalStore) PendingMedia(context.Context) ([]writer.MediaWork, error) { return nil, nil }
func (mediaSignalStore) CompleteMedia(context.Context, writer.MediaWork, []byte) (bool, error) {
	return true, nil
}
func (mediaSignalStore) DeferMedia(context.Context, writer.MediaWork, string, bool) (bool, error) {
	return true, nil
}

type failedLiveStore struct{}

func (failedLiveStore) Write(context.Context, writer.Event) (writer.Result, error) {
	return writer.Result{}, errors.New("injected storage failure")
}
func TestLiveMessageAcknowledgesOnlySuccessfulCommit(t *testing.T) {
	cfg := authManagerFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"test","tenants":["family"]}]}`)
	opts := Options{Config: cfg, Handler: &listener.Handler{Config: cfg, Store: failedLiveStore{}}}
	fatal := make(chan error, 1)
	if persistLiveMessage(context.Background(), nil, opts, testLiveMessage("failed", false), fatal) {
		t.Fatal("failed write acknowledged")
	}
	select {
	case <-fatal:
	default:
		t.Fatal("failed write did not trigger recovery")
	}
	ignored := testLiveMessage("ignored", false)
	ignored.Info.Chat = types.NewJID("999", "g.us")
	if !persistLiveMessage(context.Background(), nil, opts, ignored, fatal) {
		t.Fatal("unallowlisted event requested retention/replay")
	}
}
func TestMediaPolicyRevokedDuringDownloadNeverCommitsBytes(t *testing.T) {
	dir := t.TempDir()
	policyPath := filepath.Join(dir, "groups.json")
	if err := os.WriteFile(policyPath, []byte(`{"enabled":true,"groups":[{"jid":"120@g.us","label":"test","tenants":["family"],"copy_media":true}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.New(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	store, err := writer.New(filepath.Join(dir, "messages.db"), filepath.Join(dir, "media"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.EnsureGroups(context.Background(), cfg.Groups()); err != nil {
		t.Fatal(err)
	}
	opts := Options{Config: cfg, Handler: &listener.Handler{Config: cfg, Store: store}}
	if out := handleMessageFrom(context.Background(), nil, opts, testLiveMessage("image", true), messageSourceLive); out.Err != nil {
		t.Fatal(out.Err)
	}
	jobs, _ := store.PendingMedia(context.Background())
	client := &blockedMedia{started: make(chan struct{}), release: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- hydrateMedia(context.Background(), client, opts, store, jobs[0]) }()
	<-client.started
	// Manager's path belongs to authManagerFor's private fixture.
	// Replace policy using the public manager reload path.
	if err = os.WriteFile(policyPath, []byte(`{"enabled":true,"groups":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err = cfg.Reload(); err != nil {
		t.Fatal(err)
	}
	close(client.release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if jobs, _ = store.PendingMedia(context.Background()); len(jobs) != 0 {
		t.Fatal("revoked job not retired")
	}
	entries, _ := os.ReadDir(filepath.Join(dir, "media", "120@g.us"))
	if len(entries) != 0 {
		t.Fatal("revoked bytes committed")
	}
}
