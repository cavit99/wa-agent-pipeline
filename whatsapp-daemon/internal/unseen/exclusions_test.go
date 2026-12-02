package unseen

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"openclaw/whatsapp-daemon/internal/writer"
)

func TestSenderExclusionsPrecedeOutputAndMediaMarking(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(writer.Schema); err != nil {
		t.Fatal(err)
	}
	config := writeConfig(t, `{"enabled":true,"groups":[
		{"jid":"reception@g.us","tenants":["family","family-school"],"excluded_senders":["447700900100@s.whatsapp.net","987@lid"]},
		{"jid":"year2@g.us","tenants":["family","family-school"],"excluded_senders":["447700900100@s.whatsapp.net","987@lid"]},
		{"jid":"year5@g.us","tenants":["family","family-school"],"excluded_senders":["447700900100@s.whatsapp.net","987@lid"]},
		{"jid":"other@g.us","tenants":["family"]},
		{"jid":"main@g.us","tenants":["main"]}
	]}`)
	var serial int64
	for _, chat := range []string{"reception", "year2", "year5", "other", "main"} {
		jid := chat + "@g.us"
		insertGroup(t, db, jid, chat)
		for i, sender := range []string{"447700900100@s.whatsapp.net", "987@lid", "447700900100:4@s.whatsapp.net", "987:7@lid", "447700900101@s.whatsapp.net", ""} {
			serial++
			id := fmt.Sprintf("%s-%d", chat, i)
			insertMessage(t, db, messageFixture{
				ID: id, SourcePK: serial, ChatJID: jid, ChatLabel: chat, MsgID: id,
				SenderJID: sender, SenderName: "Bot", TS: 1777623120,
				Text: id + " mentions the assistant and quotes its reminders", MessageType: "image",
				MediaExtractedText: id + " OCR", MediaHydratedAt: 1777625900,
			})
		}
	}
	// The exclusion must cover late media hydration even outside the text window.
	if _, err := db.Exec("update whatsapp_messages set ts=1 where id='reception-1'"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`insert into whatsapp_ingest_runs(
		run_id,started_at,finished_at,mode,dry_run,allowed_group_count,status
	) values('test',1777625800,1777625940,'test',0,5,'ok')`); err != nil {
		t.Fatal(err)
	}
	for _, tenant := range []string{"family", "family-school", "main"} {
		t.Run(tenant, func(t *testing.T) {
			state := filepath.Join(t.TempDir(), "cursor")
			if err := os.WriteFile(state, []byte("1777623000"), 0o600); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			opts := Options{ConfigPath: config, Tenant: tenant, StatePath: state, NoAdvance: true,
				Now: func() time.Time { return time.Unix(1777626000, 0) }, Stdout: &out, Stderr: &bytes.Buffer{}}
			if err := runWithDB(context.Background(), db, opts); err != nil {
				t.Fatal(err)
			}
			for _, chat := range []string{"reception", "year2", "year5", "other", "main"} {
				for i := range 6 {
					id := fmt.Sprintf("%s-%d", chat, i)
					want := tenant == "main" && chat == "main" ||
						tenant == "family" && chat == "other" ||
						tenant != "main" && chat != "other" && chat != "main" && i >= 4
					if strings.Contains(out.String(), id+" mentions") != want {
						t.Fatalf("message %s: visible should be %t", id, want)
					}
				}
			}
			cursor, err := os.ReadFile(state)
			if err != nil || string(cursor) != "1777623000" {
				t.Fatalf("no-advance changed cursor: %q, %v", cursor, err)
			}
			var marked int
			if err := db.QueryRow("select count(*) from whatsapp_messages where media_surfaced_at is not null").Scan(&marked); err != nil || marked != 0 {
				t.Fatalf("no-advance marked media: %d, %v", marked, err)
			}
		})
	}
	var out bytes.Buffer
	state := filepath.Join(t.TempDir(), "cursor")
	if err := runWithDB(context.Background(), db, Options{ConfigPath: config, Tenant: "family", StatePath: state,
		Now: func() time.Time { return time.Unix(1777626000, 0) }, Stdout: &out, Stderr: &bytes.Buffer{}}); err != nil {
		t.Fatal(err)
	}
	cursor, err := os.ReadFile(state)
	if err != nil || string(cursor) != "1777625880" {
		t.Fatalf("normal successful advance changed: %q, %v", cursor, err)
	}
	var excludedMarked, parentMarked int
	if err := db.QueryRow("select count(*) from whatsapp_messages where id in ('reception-0','reception-1','reception-2','reception-3') and media_surfaced_at is not null").Scan(&excludedMarked); err != nil || excludedMarked != 0 {
		t.Fatalf("excluded media was surfaced: %d, %v", excludedMarked, err)
	}
	if err := db.QueryRow("select count(*) from whatsapp_messages where id in ('reception-4','reception-5') and media_surfaced_at is not null").Scan(&parentMarked); err != nil || parentMarked != 2 {
		t.Fatalf("parent media was not surfaced: %d, %v", parentMarked, err)
	}
}

func TestMalformedSenderExclusionsFailBeforeCursorChanges(t *testing.T) {
	for _, raw := range []string{`null`, `"447700900100@s.whatsapp.net"`, `[42]`, `[""]`, `["group@g.us"]`, `["447700900100"]`} {
		t.Run(raw, func(t *testing.T) {
			config := writeConfig(t, `{"enabled":true,"groups":[{"jid":"school@g.us","tenants":["family"],"excluded_senders":`+raw+`}]}`)
			if _, err := TenantGroupJIDs(config, "family"); err == nil {
				t.Fatal("malformed guard must not silently disappear")
			}
		})
	}
}
