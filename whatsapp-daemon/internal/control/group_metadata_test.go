package control

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"openclaw/whatsapp-daemon/internal/config"
)

type metadataFakeClient struct {
	connected, loggedIn bool
	calls               int
	read                func(context.Context, types.JID) (*types.GroupInfo, error)
}

func (f *metadataFakeClient) IsConnected() bool { return f.connected }
func (f *metadataFakeClient) IsLoggedIn() bool  { return f.loggedIn }
func (f *metadataFakeClient) GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error) {
	f.calls++
	return f.read(ctx, jid)
}
func metadataJID(s string) types.JID {
	jid, err := types.ParseJID(s)
	if err != nil {
		panic(err)
	}
	return jid
}
func metadataFixture(t *testing.T) (*GroupMetadataExecutor, *metadataFakeClient, Request, string, *types.JID) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "groups.json")
	if err := os.WriteFile(path, []byte(`{"enabled":true,"group_metadata_jids":["120@g.us","121@g.us"],"groups":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.New(path)
	if err != nil {
		t.Fatal(err)
	}
	self := metadataJID("100:2@s.whatsapp.net")
	selfLID := metadataJID("900:3@lid")
	f := &metadataFakeClient{connected: true, loggedIn: true, read: func(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
		return &types.GroupInfo{JID: jid, Participants: []types.GroupParticipant{}}, nil
	}}
	e := &GroupMetadataExecutor{config: cfg, client: f, now: time.Now, identity: func() (types.JID, types.JID) { return self, selfLID }}
	req := Request{Op: OpGroupMetadata, Tenant: "main", ChatJIDs: []string{"120@g.us"}, DeadlineAtMS: time.Now().Add(2 * time.Second).UnixMilli()}
	return e, f, req, path, &self
}

func TestGroupMetadataReturnsOnlyProviderAndPairedAliases(t *testing.T) {
	e, f, req, path, _ := metadataFixture(t)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f.read = func(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
		return &types.GroupInfo{JID: jid, ParticipantCount: 3, Participants: []types.GroupParticipant{
			{JID: metadataJID("901:4@lid"), PhoneNumber: metadataJID("101@s.whatsapp.net")},
			{JID: metadataJID("902@lid")},
			{JID: metadataJID("903@lid")},
		}}, nil
	}
	e.getPN = func(_ context.Context, lid types.JID) (types.JID, error) {
		if lid.User == "902" {
			return metadataJID("102@s.whatsapp.net"), nil
		}
		return types.EmptyJID, errors.New("no known alias")
	}
	got, err := e.Read(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.SelfJIDs, []string{"100@s.whatsapp.net", "900@lid"}) || got.SelfLIDStatus != "known" || got.ObservedAtMS == 0 {
		t.Fatalf("wrong observer: %#v", got)
	}
	want := []GroupMember{{JIDs: []string{"101@s.whatsapp.net", "901@lid"}, PNStatus: "known"}, {JIDs: []string{"102@s.whatsapp.net", "902@lid"}, PNStatus: "known"}, {JIDs: []string{"903@lid"}, PNStatus: "unknown"}}
	if len(got.Groups) != 1 || got.Groups[0].ParticipantCount != 3 || !reflect.DeepEqual(got.Groups[0].Participants, want) || f.calls != 1 {
		t.Fatalf("wrong roster: %#v", got)
	}
	data, _ := json.Marshal(got)
	for _, forbidden := range []string{"subject", "sender", "message", "media", "body", "auth", "is_admin"} {
		if strings.Contains(string(data), `"`+forbidden+`"`) {
			t.Fatalf("unexpected metadata %s", forbidden)
		}
	}
	after, _ := os.ReadFile(path)
	if string(after) != string(original) {
		t.Fatal("read changed operator config")
	}
}

func TestGroupMetadataRefusesScopeSelectorsAndInvalidDeadlineBeforeProvider(t *testing.T) {
	for name, change := range map[string]func(*Request){
		"wrong tenant": func(r *Request) { r.Tenant = "family" },
		"unscoped":     func(r *Request) { r.ChatJIDs = []string{"999@g.us"} },
		"direct":       func(r *Request) { r.ChatJIDs = []string{"100@s.whatsapp.net"} },
		"duplicate":    func(r *Request) { r.ChatJIDs = []string{"120@g.us", "120@g.us"} },
		"too many":     func(r *Request) { r.ChatJIDs = []string{"1@g.us", "2@g.us", "3@g.us", "4@g.us", "5@g.us", "6@g.us"} },
		"history":      func(r *Request) { r.AnchorMsgID = "history-id" },
		"captured":     func(r *Request) { r.CapturedAnchor = &Anchor{} },
		"single chat":  func(r *Request) { r.ChatJID = "120@g.us" },
		"before":       func(r *Request) { r.BeforeUnix = 1 },
		"limit":        func(r *Request) { r.Limit = 50 },
		"expired":      func(r *Request) { r.DeadlineAtMS = time.Now().Add(-time.Second).UnixMilli() },
		"extension":    func(r *Request) { r.DeadlineAtMS = time.Now().Add(9 * time.Second).UnixMilli() },
	} {
		t.Run(name, func(t *testing.T) {
			e, f, req, _, _ := metadataFixture(t)
			change(&req)
			if got, err := e.Read(context.Background(), req); err == nil || got != nil || f.calls != 0 {
				t.Fatalf("request reached provider: got=%#v calls=%d err=%v", got, f.calls, err)
			}
		})
	}
}

func TestGroupMetadataRechecksConnectedIdentityScopeAndCancellation(t *testing.T) {
	for _, mode := range []string{"disconnected before", "unpaired before", "identity during", "disconnect during", "scope during", "caller deadline"} {
		t.Run(mode, func(t *testing.T) {
			e, f, req, path, self := metadataFixture(t)
			ctx := context.Background()
			cancel := func() {}
			if mode == "caller deadline" {
				ctx, cancel = context.WithTimeout(ctx, 15*time.Millisecond)
			}
			defer cancel()
			if mode == "disconnected before" {
				f.connected = false
			}
			if mode == "unpaired before" {
				f.loggedIn = false
			}
			f.read = func(ctx context.Context, jid types.JID) (*types.GroupInfo, error) {
				switch mode {
				case "identity during":
					*self = metadataJID("200@s.whatsapp.net")
				case "disconnect during":
					f.connected = false
				case "scope during":
					if err := os.WriteFile(path, []byte(`{"enabled":true,"groups":[]}`), 0600); err != nil {
						t.Fatal(err)
					}
				case "caller deadline":
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return &types.GroupInfo{JID: jid}, nil
			}
			if got, err := e.Read(ctx, req); err == nil || got != nil {
				t.Fatalf("retired request returned roster: %#v %v", got, err)
			}
			if strings.HasSuffix(mode, "before") && f.calls != 0 {
				t.Fatal("disconnected client called provider")
			}
		})
	}
}

func TestGroupMetadataRejectsIncompleteConflictingAndOversizedRoster(t *testing.T) {
	for _, mode := range []string{"foreign group", "count mismatch", "unknown identity", "conflicting aliases", "oversized"} {
		t.Run(mode, func(t *testing.T) {
			e, f, req, _, _ := metadataFixture(t)
			f.read = func(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
				info := &types.GroupInfo{JID: jid, Participants: []types.GroupParticipant{{JID: metadataJID("101@s.whatsapp.net")}}}
				switch mode {
				case "foreign group":
					info.JID = metadataJID("999@g.us")
				case "count mismatch":
					info.ParticipantCount = 2
				case "unknown identity":
					info.Participants[0].JID = types.EmptyJID
				case "conflicting aliases":
					info.Participants[0].PhoneNumber = metadataJID("102@s.whatsapp.net")
				case "oversized":
					info.Participants = make([]types.GroupParticipant, 1025)
				}
				return info, nil
			}
			if got, err := e.Read(context.Background(), req); err == nil || got != nil {
				t.Fatalf("unsafe roster returned: %#v %v", got, err)
			}
		})
	}
}

func TestGroupMetadataIPCUsesExistingMainOnlyBoundedReadBranch(t *testing.T) {
	for _, tenant := range []string{"main", "family"} {
		t.Run(tenant, func(t *testing.T) {
			e, f, req, _, _ := metadataFixture(t)
			req.Tenant = tenant
			oldExecutor := &fakeExecutor{}
			srv := &Server{Executor: oldExecutor, GroupMetadata: e}
			serverConn, conn := net.Pipe()
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			go func() { defer close(done); srv.handleConn(context.Background(), serverConn) }()
			if err := json.NewEncoder(conn).Encode(req); err != nil {
				t.Fatal(err)
			}
			var evt Event
			if err := json.NewDecoder(conn).Decode(&evt); err != nil {
				t.Fatal(err)
			}
			<-done
			if oldExecutor.calls != 0 {
				t.Fatal("metadata called history executor")
			}
			if tenant == "main" {
				if evt.Verdict != VerdictViable || evt.GroupMetadata == nil || f.calls != 1 {
					t.Fatalf("invalid metadata event: %#v", evt)
				}
			} else if evt.Verdict != VerdictError || evt.GroupMetadata != nil || f.calls != 0 {
				t.Fatalf("foreign tenant reached provider: %#v", evt)
			}
		})
	}
}
