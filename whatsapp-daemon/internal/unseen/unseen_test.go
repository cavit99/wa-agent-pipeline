package unseen

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"openclaw/whatsapp-daemon/internal/sqlite"
	"openclaw/whatsapp-daemon/internal/writer"
)

func TestTenantGroupJIDsFiltersByTenant(t *testing.T) {
	config := writeConfig(t, `{
		"enabled": true,
		"groups": [
			{"jid": "family@g.us", "label": "family", "tenants": ["family"]},
			{"jid": "main@g.us", "label": "main", "tenants": ["main"]},
			{"jid": "shared@g.us", "label": "shared", "tenants": ["family", "main"]}
		]
	}`)
	got, err := TenantGroupJIDs(config, "family")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "family@g.us,shared@g.us" {
		t.Fatalf("family jids = %#v", got)
	}
	got, err = TenantGroupJIDs(config, "main")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "main@g.us,shared@g.us" {
		t.Fatalf("main jids = %#v", got)
	}
}

func TestTenantGroupJIDsRejectsMissingTenants(t *testing.T) {
	config := writeConfig(t, `{"enabled": true, "groups": [{"jid": "x@g.us", "label": "x"}]}`)
	_, err := TenantGroupJIDs(config, "family")
	if err == nil {
		t.Fatal("expected missing tenants error")
	}
	want := "invalid or missing tenants for group x@g.us: expected non-empty list of strings"
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err.Error(), want)
	}
}

func TestTenantGroupJIDsDisabledReturnsEmpty(t *testing.T) {
	config := writeConfig(t, `{"enabled": false, "groups": [{"jid": "x@g.us", "label": "x"}]}`)
	got, err := TenantGroupJIDs(config, "family")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("disabled config jids = %#v, want empty", got)
	}
}

func TestRunFormatsMessagesAdvancesCursorAndMarksHydratedRows(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(writer.Schema); err != nil {
		t.Fatal(err)
	}
	insertGroup(t, db, "family@g.us", "Family Chat")
	insertGroup(t, db, "shared@g.us", "Shared Chat")
	insertGroup(t, db, "main@g.us", "Main Chat")
	insertMessage(t, db, messageFixture{
		ID:                 "old-image",
		SourcePK:           1,
		ChatJID:            "family@g.us",
		ChatLabel:          "Family Chat",
		MsgID:              "old-image",
		SenderName:         "Sam",
		TS:                 1777620600,
		MessageType:        "image",
		MediaPath:          "/cache/photo.jpg",
		MediaExtractedText: "Schedule\nchanged",
		MediaExtractedBy:   "ocr",
		MediaHydratedAt:    1777625900,
	})
	insertMessage(t, db, messageFixture{
		ID:          "new-text",
		SourcePK:    2,
		ChatJID:     "family@g.us",
		ChatLabel:   "Family Chat",
		MsgID:       "new-text",
		SenderName:  "Example Sender",
		TS:          1777623120,
		Text:        "Hello\nfamily",
		MessageType: "text",
	})
	insertMessage(t, db, messageFixture{
		ID:          "shared-doc",
		SourcePK:    3,
		ChatJID:     "shared@g.us",
		ChatLabel:   "Shared Chat",
		MsgID:       "shared-doc",
		TS:          1777623600,
		MessageType: "document",
		MediaTitle:  "agenda.pdf",
		MediaSize:   2516582,
	})
	insertMessage(t, db, messageFixture{
		ID:          "skip-sticker",
		SourcePK:    4,
		ChatJID:     "family@g.us",
		ChatLabel:   "Family Chat",
		MsgID:       "skip-sticker",
		SenderName:  "Sam",
		TS:          1777623900,
		MessageType: "sticker",
	})
	insertMessage(t, db, messageFixture{
		ID:          "other-tenant",
		SourcePK:    5,
		ChatJID:     "main@g.us",
		ChatLabel:   "Main Chat",
		MsgID:       "other-tenant",
		SenderName:  "Other Sender",
		TS:          1777624200,
		Text:        "not visible",
		MessageType: "text",
	})
	if _, err := db.Exec(`insert into whatsapp_ingest_runs(
		run_id, started_at, finished_at, mode, dry_run, allowed_group_count, status
	) values(?, ?, ?, ?, ?, ?, ?)`, "run-1", 1777625800, 1777625940, "test", 0, 2, "ok"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`insert into whatsapp_ingest_runs(
		run_id, started_at, finished_at, mode, dry_run, allowed_group_count, status
	) values(?, ?, ?, ?, ?, ?, ?)`, "run-pending", 1777625900, 1777625990, "test", 0, 2, "pending"); err != nil {
		t.Fatal(err)
	}
	config := writeConfig(t, `{
		"enabled": true,
		"groups": [
			{"jid": "family@g.us", "label": "Family Chat", "tenants": ["family"]},
			{"jid": "shared@g.us", "label": "Shared Chat", "tenants": ["family", "main"]},
			{"jid": "main@g.us", "label": "Main Chat", "tenants": ["main"]}
		]
	}`)
	statePath := filepath.Join(t.TempDir(), "state", "whatsapp_seen_ts.family")
	since := 1.0
	var out, errOut bytes.Buffer
	err = runWithDB(context.Background(), db, Options{
		ConfigPath: config,
		Tenant:     "family",
		StatePath:  statePath,
		SinceHours: &since,
		Now:        func() time.Time { return time.Unix(1777626000, 0) },
		Stdout:     &out,
		Stderr:     &errOut,
	})
	if err != nil {
		t.Fatal(err)
	}
	if errOut.String() != "" {
		t.Fatalf("stderr = %q", errOut.String())
	}
	want := "# Unseen parent-group messages since 2026-05-01 08:00 UTC\n" +
		"# 3 messages across 2 group(s)\n" +
		"\n" +
		"## Family Chat — jid: `family@g.us`  (2 messages)\n" +
		"\n" +
		"### New messages\n" +
		"- [Fri 01 May 2026 07:30] [Sam] [image: *.jpg] → extracted (ocr): Schedule / changed\n" +
		"- [Fri 01 May 2026 08:12] [Example Sender] Hello / family\n" +
		"\n" +
		"## Shared Chat — jid: `shared@g.us`  (1 messages)\n" +
		"\n" +
		"### New messages\n" +
		"- [Fri 01 May 2026 08:20] [?] [document: agenda.pdf · 2.4MB]\n" +
		"\n"
	if out.String() != want {
		t.Fatalf("stdout mismatch\nwant:\n%s\ngot:\n%s", want, out.String())
	}
	state, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(state)) != "1777625880" {
		t.Fatalf("state cursor = %q", string(state))
	}
	var surfaced sql.NullInt64
	if err := db.QueryRow("select media_surfaced_at from whatsapp_messages where id='old-image'").Scan(&surfaced); err != nil {
		t.Fatal(err)
	}
	if !surfaced.Valid || surfaced.Int64 != 1777626000 {
		t.Fatalf("media_surfaced_at = %#v", surfaced)
	}
}

func TestRecentContextPrecedesNewMessages(t *testing.T) {
	db := contextTestDB(t, writer.Schema)
	const newTS = 1777623120
	for i, msg := range []messageFixture{
		{ID: "expired", Text: "outside the lookback", TS: newTS - recentContextSeconds - 1},
		{ID: "boundary", Text: "at the lookback boundary", TS: newTS - recentContextSeconds},
		{ID: "pot", SenderName: "Sam", Text: "The example total is £350.", TS: 1777622340},
		{ID: "excluded", SenderJID: "987:4@lid", Text: "excluded sender", TS: 1777623010},
		{ID: "reaction", MessageType: "reaction", Text: "reaction content", TS: 1777623020},
		{ID: "deleted", Text: "deleted content", FromMe: true, TS: 1777623030},
		{ID: "empty", MessageType: "poll_vote", Text: " \n\t ", FromMe: true, TS: 1777623040},
		{ID: "my-reply", SenderName: "Me", Text: "I'll upload the sample", FromMe: true, TS: 1777623060,
			MediaHydratedAt: 1777625900, MediaExtractedText: "old OCR"},
		{ID: "paid", SenderName: "Example Sender", Text: "Receipt uploaded ♥️", TS: newTS},
	} {
		msg.SourcePK = int64(i + 1)
		msg.ChatJID, msg.ChatLabel, msg.MsgID = "family@g.us", "Family Chat", msg.ID
		insertMessage(t, db, msg)
	}
	if _, err := db.Exec("update whatsapp_messages set deleted_or_missing=1 where id='deleted'"); err != nil {
		t.Fatal(err)
	}
	for id, quote := range map[string]string{
		"pot":  "  Who has\r\n\t the sample total?  ",
		"paid": "Payment link\u2028" + strings.Repeat("界", 200),
	} {
		raw, err := json.Marshal(writer.ProviderContext{QuotedText: quote, QuotedType: "text"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("update whatsapp_messages set provider_context=? where id=?", string(raw), id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`insert into whatsapp_ingest_runs(
		run_id,started_at,finished_at,mode,dry_run,allowed_group_count,status
	) values('context',1777625800,1777625940,'test',0,1,'ok')`); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	opts := contextTestOptions(t, &out)
	opts.NoAdvance = false
	if err := runWithDB(context.Background(), db, opts); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	want := "# Unseen parent-group messages since 2026-05-01 08:00 UTC\n" +
		"# 1 messages across 1 group(s)\n\n" +
		"## Family Chat — jid: `family@g.us`  (1 messages)\n\n" +
		"### Recent context (already seen, for thread continuity only)\n" +
		"- [Fri 24 Apr 2026 08:12] [?] at the lookback boundary\n" +
		"- [Fri 01 May 2026 07:59] [Sam] The example total is £350. (replying to: \"Who has the sample total?\")\n" +
		"- [Fri 01 May 2026 08:11] [Me] I'll upload the sample\n\n" +
		"### New messages\n" +
		"- [Fri 01 May 2026 08:12] [Example Sender] Receipt uploaded ♥️ (replying to: \"Payment link " + strings.Repeat("界", 186) + "…\")\n\n"
	if got != want {
		t.Fatalf("stdout mismatch\nwant:\n%s\ngot:\n%s", want, got)
	}
	var surfaced sql.NullInt64
	if err := db.QueryRow("select media_surfaced_at from whatsapp_messages where id='my-reply'").Scan(&surfaced); err != nil || surfaced.Valid {
		t.Fatalf("context media was surfaced: %v, %v", surfaced, err)
	}
	if state, err := os.ReadFile(opts.StatePath); err != nil || string(state) != "1777625880" {
		t.Fatalf("cursor = %q, %v", state, err)
	}
}

func TestNoUnseenMessagesProducesNoOutput(t *testing.T) {
	db := contextTestDB(t, writer.Schema)
	insertMessage(t, db, messageFixture{ID: "history", SourcePK: 1, ChatJID: "family@g.us", ChatLabel: "Family Chat",
		MsgID: "history", TS: 1777622340, Text: "Prior conversation"})
	insertMessage(t, db, messageFixture{ID: "reaction", SourcePK: 2, ChatJID: "family@g.us", ChatLabel: "Family Chat",
		MsgID: "reaction", TS: 1777623120, MessageType: "reaction"})
	for _, format := range []string{"", "markdown", "json"} {
		t.Run(format, func(t *testing.T) {
			var out bytes.Buffer
			opts := contextTestOptions(t, &out)
			opts.Format = format
			if err := runWithDB(context.Background(), db, opts); err != nil {
				t.Fatal(err)
			}
			want := ""
			if format == "json" {
				want = "{\"cutoff\":1777622400,\"count\":0,\"chats\":[]}\n"
			}
			if out.String() != want {
				t.Fatalf("stdout = %q, want %q", out.String(), want)
			}
		})
	}
}

func TestRunJSONIncludesRecentContextQuotesAndMedia(t *testing.T) {
	local := time.Local
	time.Local = time.FixedZone("fixture", 3600)
	t.Cleanup(func() { time.Local = local })

	const jid = "120363000000000001@g.us"
	const label = "Example Chat"
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fixture#1?.db")
	w, err := writer.New(dbPath, filepath.Join(dir, "media"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", sqlite.FileDSN(dbPath))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	insertGroup(t, db, jid, label)
	insertMessage(t, db, messageFixture{
		ID: "history", SourcePK: 1, ChatJID: jid, ChatLabel: label, MsgID: "history",
		TS: 1777622340, FromMe: true, SenderName: "Sam", Text: "Example response",
	})
	insertMessage(t, db, messageFixture{
		ID: "new", SourcePK: 2, ChatJID: jid, ChatLabel: label, MsgID: "new",
		TS: 1777623120, Text: "Example caption\nSecond line", MessageType: "document",
		MediaTitle: "fixture.pdf", MediaExtractedText: "Page 1\nPage 2", MediaHydratedAt: 1777623500,
	})
	if _, err := db.Exec("update whatsapp_messages set provider_context=? where id=?",
		`{"quotedText":"  First\r\n\t question?  "}`, "history"); err != nil {
		t.Fatal(err)
	}
	longQuote := strings.Repeat("界", quotedSnippetChars+1)
	rawQuote, err := json.Marshal(writer.ProviderContext{QuotedText: "  Example\tquote " + longQuote})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`update whatsapp_messages set provider_context=?, media_type='document',
		media_local_path='media/fixture.pdf', media_hydration_status='ok' where id='new'`, string(rawQuote)); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	opts := contextTestOptions(t, &out)
	opts.DBPath = dbPath
	opts.ConfigPath = writeConfig(t, `{"enabled":true,"groups":[{"jid":"120363000000000001@g.us","tenants":["family-school"]}]}`)
	opts.Tenant = "family-school"
	opts.Format = "json"
	if err := Run(context.Background(), opts); err != nil {
		t.Fatal(err)
	}

	var want bytes.Buffer
	err = json.Compact(&want, []byte(`{
		"cutoff":1777622400,"count":1,"chats":[{
			"chatJid":"120363000000000001@g.us","chatLabel":"Example Chat","recentContext":[{
				"id":"history","chatJid":"120363000000000001@g.us","chatLabel":"Example Chat",
				"localTime":"2026-05-01 08:59:00","ts":1777622340,"senderName":"Sam",
				"fromMe":true,"text":"Example response","quotedText":"First question?",
				"mediaType":"","mediaTitle":"","mediaLocalPath":"","mediaExtractedText":"","mediaHydrationStatus":""
			}],"messages":[{
				"id":"new","chatJid":"120363000000000001@g.us","chatLabel":"Example Chat",
				"localTime":"2026-05-01 09:12:00","ts":1777623120,"senderName":"",
				"fromMe":false,"text":"Example caption\nSecond line","quotedText":"Example quote `+longQuote+`",
				"mediaType":"document","mediaTitle":"fixture.pdf","mediaLocalPath":"media/fixture.pdf",
				"mediaExtractedText":"Page 1\nPage 2","mediaHydrationStatus":"ok"
			}]
		}]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	want.WriteByte('\n')
	if out.String() != want.String() {
		t.Fatalf("stdout mismatch\nwant: %s\ngot: %s", want.String(), out.String())
	}
}

func TestRunRejectsInvalidFormat(t *testing.T) {
	var out bytes.Buffer
	opts := contextTestOptions(t, &out)
	opts.DBPath = filepath.Join(t.TempDir(), "must-not-create.db")
	opts.Format = "yaml"
	err := Run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), `invalid --format "yaml"; expected markdown or json`) {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("unexpected stdout: %q", out.String())
	}
	if _, err := os.Stat(opts.DBPath); !os.IsNotExist(err) {
		t.Fatalf("invalid format should leave the database unopened: %v", err)
	}
}

func TestRecentContextLimitOnLegacySchema(t *testing.T) {
	schema := strings.Replace(writer.Schema, "  provider_context text,\n", "", 1)
	db := contextTestDB(t, schema)
	for i := range 10 {
		id := fmt.Sprintf("history-%02d", i)
		insertMessage(t, db, messageFixture{ID: id, SourcePK: int64(i + 1), ChatJID: "family@g.us", ChatLabel: "Family Chat",
			MsgID: id, TS: 1777622300 + int64(i), Text: id})
	}
	insertMessage(t, db, messageFixture{ID: "new", SourcePK: 11, ChatJID: "family@g.us", ChatLabel: "Family Chat",
		MsgID: "new", TS: 1777623120, Text: "New text"})
	var out bytes.Buffer
	if err := runWithDB(context.Background(), db, contextTestOptions(t, &out)); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	if strings.Contains(got, "history-00") || strings.Contains(got, "history-01") || strings.Contains(got, "(replying to:") {
		t.Fatalf("unexpected context: %s", got)
	}
	last := -1
	for i := 2; i < 10; i++ {
		pos := strings.Index(got, fmt.Sprintf("history-%02d", i))
		if pos <= last {
			t.Fatalf("context missing or out of chronological order: %s", got)
		}
		last = pos
	}
	if pos := strings.Index(got, "### New messages"); pos <= last || !strings.Contains(got[pos:], "New text") {
		t.Fatalf("missing new section after context: %s", got)
	}
}

func contextTestDB(t *testing.T, schema string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	insertGroup(t, db, "family@g.us", "Family Chat")
	return db
}

func contextTestOptions(t *testing.T, out *bytes.Buffer) Options {
	t.Helper()
	since := 1.0
	return Options{
		ConfigPath: writeConfig(t, `{"enabled":true,"groups":[{"jid":"family@g.us","tenants":["family"],"excluded_senders":["987@lid"]}]}`),
		Tenant:     "family", StatePath: filepath.Join(t.TempDir(), "cursor"), SinceHours: &since, NoAdvance: true,
		Now: func() time.Time { return time.Unix(1777626000, 0) }, Stdout: out, Stderr: &bytes.Buffer{},
	}
}

type messageFixture struct {
	ID                 string
	SourcePK           int64
	ChatJID            string
	ChatLabel          string
	MsgID              string
	SenderJID          string
	SenderName         string
	TS                 int64
	FromMe             bool
	Text               string
	MessageType        string
	MediaTitle         string
	MediaPath          string
	MediaSize          int64
	MediaExtractedText string
	MediaExtractedBy   string
	MediaHydratedAt    int64
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "whatsapp_groups.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func insertGroup(t *testing.T, db *sql.DB, jid, label string) {
	t.Helper()
	_, err := db.Exec(`insert into whatsapp_groups(
		jid, label, ingest_text, ingest_media_metadata, copy_media, index_embeddings, updated_at
	) values(?, ?, 1, 1, 0, 0, ?)`, jid, label, 1777620000)
	if err != nil {
		t.Fatal(err)
	}
}

func insertMessage(t *testing.T, db *sql.DB, msg messageFixture) {
	t.Helper()
	_, err := db.Exec(`insert into whatsapp_messages(
		id, source_pk, chat_jid, chat_label, msg_id, sender_jid, sender_name, ts, from_me, text, raw_type,
		message_type, media_title, media_path, media_size, text_hash, ingested_at,
		media_extracted_text, media_extracted_by, media_hydrated_at
	) values(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		msg.ID, msg.SourcePK, msg.ChatJID, msg.ChatLabel, msg.MsgID, nullEmpty(msg.SenderJID), nullEmpty(msg.SenderName),
		msg.TS, msg.FromMe, nullEmpty(msg.Text), nullEmpty(msg.MessageType), nullEmpty(msg.MediaTitle),
		nullEmpty(msg.MediaPath), nullZero(msg.MediaSize), msg.ID+"-hash", 1777620000,
		nullEmpty(msg.MediaExtractedText), nullEmpty(msg.MediaExtractedBy), nullZero(msg.MediaHydratedAt),
	)
	if err != nil {
		t.Fatal(err)
	}
}

func nullEmpty(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func nullZero(value int64) any {
	if value == 0 {
		return nil
	}
	return value
}
