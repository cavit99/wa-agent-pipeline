package control

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"

	"openclaw/whatsapp-daemon/internal/sqlite"
)

func capturedFixture(t *testing.T) (*DaemonBackfillExecutor, Request) {
	t.Helper()
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	self := types.NewJID("447", types.DefaultUserServer)
	self.Device = 23
	e := &DaemonBackfillExecutor{Config: controlConfigFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"captured","tenants":["main"],"start_at":"2026-11-09T00:00:00Z"}]}`),
		Client: &whatsmeow.Client{Store: &store.Device{ID: &self, LID: types.NewJID("99", types.HiddenUserServer)}}, Now: func() time.Time { return now }}
	req := Request{Op: OpBackfill, ChatJID: "120@g.us", Tenant: "main", Limit: 50,
		CapturedAnchor: &Anchor{ChatJID: "120@g.us", MsgID: "provider-header-1", SenderJID: "491:41@s.whatsapp.net", Timestamp: now.Add(-time.Hour).Unix()}}
	return e, req
}

func TestCapturedAnchorUsesExactProviderRequestWithoutSeedingArchive(t *testing.T) {
	e, req := capturedFixture(t)
	e.DBPath = filepath.Join(t.TempDir(), "must-not-create.sqlite")
	anchor, err := e.resolveAnchor(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(e.DBPath); !os.IsNotExist(err) {
		t.Fatalf("captured metadata opened/created an archive: %v", err)
	}
	info, err := anchor.MessageInfo()
	if err != nil {
		t.Fatal(err)
	}
	wire := (&whatsmeow.Client{}).BuildHistorySyncRequest(info, req.Limit).GetProtocolMessage().GetPeerDataOperationRequestMessage().GetHistorySyncOnDemandRequest()
	if wire.GetChatJID() != req.ChatJID || wire.GetOldestMsgID() != req.CapturedAnchor.MsgID || wire.GetOldestMsgFromMe() ||
		wire.GetOldestMsgTimestampMS() != req.CapturedAnchor.Timestamp || wire.GetOnDemandMsgCount() != 50 {
		t.Fatalf("request differs from captured header: %#v", wire)
	}
}

func TestCapturedAnchorRefusesInvalidScopeCutoffAndCurrentBot(t *testing.T) {
	for _, name := range []string{"foreign-chat", "tenant", "missing-tenant", "before", "local-id", "old", "future", "sender", "id", "watch", "no-cutoff", "wrong-from-me", "missing-bot", "revoked"} {
		t.Run(name, func(t *testing.T) {
			e, req := capturedFixture(t)
			switch name {
			case "foreign-chat":
				req.CapturedAnchor.ChatJID = "999@g.us"
			case "tenant":
				req.Tenant = "family"
			case "missing-tenant":
				req.Tenant = ""
			case "before":
				req.BeforeUnix = 1
			case "local-id":
				req.AnchorMsgID = "local"
			case "old":
				req.CapturedAnchor.Timestamp = time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC).Unix()
			case "future":
				req.CapturedAnchor.Timestamp = e.Now().Add(time.Second).Unix()
			case "sender":
				req.CapturedAnchor.SenderJID = "120@g.us"
			case "id":
				req.CapturedAnchor.MsgID = "embedded\nheader"
			case "watch":
				req.Op = OpWatch
			case "no-cutoff":
				e.Config = controlConfigFor(t, `{"enabled":true,"groups":[{"jid":"120@g.us","label":"captured","tenants":["main"]}]}`)
			case "wrong-from-me":
				req.CapturedAnchor.FromMe = true
			case "missing-bot":
				e.Client.Store.ID = nil
			case "revoked":
				e.Config = controlConfigFor(t, `{"enabled":true,"groups":[]}`)
			}
			if _, err := e.resolveAnchor(context.Background(), req); err == nil {
				t.Fatal("invalid captured anchor accepted")
			}
		})
	}
	e, req := capturedFixture(t)
	req.CapturedAnchor.SenderJID = "99:4@lid"
	req.CapturedAnchor.FromMe = true
	if _, err := e.resolveAnchor(context.Background(), req); err != nil {
		t.Fatalf("actual paired LID rejected: %v", err)
	}
}

func TestDefaultLocalAnchorAndPriorProviderMediaSurviveCapturedLookupAndReopen(t *testing.T) {
	e, req := capturedFixture(t)
	e.DBPath = filepath.Join(t.TempDir(), "messages.sqlite")
	media := filepath.Join(t.TempDir(), "media")
	if err := os.MkdirAll(media, 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(media, "existing.jpg")
	if err := os.WriteFile(file, []byte("synthetic media"), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := sqlite.Open(e.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	// Existing local-anchor columns plus retained provider/media facts. This
	// feature has no schema mutation; normal capture migration is proven apart.
	if err := db.ExecScript(`create table whatsapp_messages(id text primary key,source_pk integer,chat_jid text,msg_id text,sender_jid text,ts integer,from_me integer,ingested_at integer,text text,provider_context text,media_local_path text);`); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`insert into whatsapp_messages values(?,?,?,?,?,?,?,?,?,?,?)`, "prior-id", int64(1), req.ChatJID, "local-real", "491@s.whatsapp.net", req.CapturedAnchor.Timestamp-1,
		int64(0), req.CapturedAnchor.Timestamp, "synthetic existing row", `{"mentionedJids":["447@s.whatsapp.net"],"senderJids":["491@s.whatsapp.net"]}`, file); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	read := func() []map[string]any {
		db, err := sqlite.Open(e.DBPath)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		rows, err := db.Query("select id,msg_id,text,provider_context,media_local_path from whatsapp_messages order by id")
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	before := read()
	local, err := e.resolveAnchor(context.Background(), Request{ChatJID: req.ChatJID})
	if err != nil || local.MsgID != "local-real" {
		t.Fatalf("default local lookup changed: %#v %v", local, err)
	}
	local, err = e.resolveAnchor(context.Background(), Request{ChatJID: req.ChatJID, AnchorMsgID: "local-real"})
	if err != nil || local.MsgID != "local-real" {
		t.Fatalf("explicit local lookup changed: %#v %v", local, err)
	}
	if _, err := e.resolveAnchor(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	db, err = sqlite.Open(e.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if after := read(); !reflect.DeepEqual(before, after) || len(after) != 1 {
		t.Fatalf("lookup changed old rows: %#v", after)
	}
	file = before[0]["media_local_path"].(string)
	if data, err := os.ReadFile(file); err != nil || string(data) != "synthetic media" {
		t.Fatalf("existing media changed: %q %v", data, err)
	}
}

func TestServerRejectsForeignCapturedAnchorBeforeExecutor(t *testing.T) {
	e, req := capturedFixture(t)
	req.CapturedAnchor.ChatJID = "999@g.us"
	exec := &fakeExecutor{}
	srv := &Server{Config: e.Config, Executor: exec}
	serverConn, client := net.Pipe()
	defer client.Close()
	go srv.handleConn(context.Background(), serverConn)
	if err := json.NewEncoder(client).Encode(req); err != nil {
		t.Fatal(err)
	}
	var event Event
	if err := json.NewDecoder(client).Decode(&event); err != nil {
		t.Fatal(err)
	}
	if event.Verdict != VerdictError || atomic.LoadInt32(&exec.calls) != 0 {
		t.Fatalf("foreign header reached executor: %#v", event)
	}
}
