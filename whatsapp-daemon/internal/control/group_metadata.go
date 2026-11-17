package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"openclaw/whatsapp-daemon/internal/config"
)

const OpGroupMetadata = "group_metadata"
const MaxGroupMetadataBytes = 512 * 1024

type GroupMetadata struct {
	ObservedAtMS  int64         `json:"observed_at_ms"`
	SelfJIDs      []string      `json:"self_jids"` // The daemon observer, not Native's bot identity.
	SelfLIDStatus string        `json:"self_lid_status"`
	Groups        []GroupRoster `json:"groups"`
}
type GroupRoster struct {
	ChatJID          string        `json:"chat_jid"`
	ParticipantCount int           `json:"participant_count"`
	Participants     []GroupMember `json:"participants"`
}
type GroupMember struct {
	JIDs     []string `json:"jids"`
	PNStatus string   `json:"pn_status"`
}
type GroupMetadataReader interface {
	Read(context.Context, Request) (*GroupMetadata, error)
}
type groupMetadataClient interface {
	IsConnected() bool
	IsLoggedIn() bool
	GetGroupInfo(context.Context, types.JID) (*types.GroupInfo, error)
}
type GroupMetadataExecutor struct {
	config   *config.Manager
	client   groupMetadataClient
	identity func() (types.JID, types.JID)
	getPN    func(context.Context, types.JID) (types.JID, error)
	getLID   func(context.Context, types.JID) (types.JID, error)
	now      func() time.Time
}

// Reuse the actual connected client. GetGroupInfo performs the SDK's normal
// roster/LID/contact cache maintenance; this owner has no archive/config/send
// writer, no auth constructor and no membership/history/media operation.
func NewGroupMetadataExecutor(client *whatsmeow.Client, cfg *config.Manager) *GroupMetadataExecutor {
	e := &GroupMetadataExecutor{client: client, config: cfg, now: time.Now}
	e.identity = func() (types.JID, types.JID) {
		if client == nil || client.Store == nil || client.Store.ID == nil {
			return types.EmptyJID, types.EmptyJID
		}
		return client.Store.ID.ToNonAD(), client.Store.LID.ToNonAD()
	}
	e.getPN = func(ctx context.Context, lid types.JID) (types.JID, error) {
		if client == nil || client.Store == nil || client.Store.LIDs == nil {
			return types.EmptyJID, nil
		}
		return client.Store.LIDs.GetPNForLID(ctx, lid)
	}
	e.getLID = func(ctx context.Context, pn types.JID) (types.JID, error) {
		if client == nil || client.Store == nil || client.Store.LIDs == nil {
			return types.EmptyJID, nil
		}
		return client.Store.LIDs.GetLIDForPN(ctx, pn)
	}
	return e
}

func personalAlias(jid types.JID) (types.JID, bool) {
	jid = jid.ToNonAD()
	if jid.User == "" || len(jid.User) > 32 || jid.Integrator != 0 || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) {
		return types.EmptyJID, false
	}
	for _, c := range jid.User {
		if c < '0' || c > '9' {
			return types.EmptyJID, false
		}
	}
	return jid, true
}

func (e *GroupMetadataExecutor) Read(ctx context.Context, req Request) (*GroupMetadata, error) {
	if e == nil || e.client == nil || e.config == nil || e.identity == nil || e.now == nil || req.Op != OpGroupMetadata || req.Tenant != "main" ||
		req.ChatJID != "" || req.AnchorMsgID != "" || req.CapturedAnchor != nil || req.BeforeUnix != 0 || req.Limit != 0 || len(req.ChatJIDs) < 1 || len(req.ChatJIDs) > 5 {
		return nil, fmt.Errorf("finite main group metadata request required")
	}
	now := e.now()
	until := time.UnixMilli(req.DeadlineAtMS)
	if !until.After(now) || until.Sub(now) > 8*time.Second {
		return nil, fmt.Errorf("original group metadata deadline required")
	}
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	scope, scopeHash, err := e.config.GroupMetadataScope()
	if err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for _, id := range scope {
		allowed[id] = true
	}
	seen := map[string]bool{}
	for _, id := range req.ChatJIDs {
		if !allowed[id] || seen[id] {
			return nil, fmt.Errorf("group metadata outside operator scope")
		}
		seen[id] = true
	}
	self, lid := e.identity()
	self, selfOK := personalAlias(self)
	lid, lidOK := personalAlias(lid)
	if !selfOK || self.Server != types.DefaultUserServer || lidOK && lid.Server != types.HiddenUserServer {
		return nil, fmt.Errorf("current paired metadata observer required")
	}
	current := func() error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("group metadata deadline or caller retired")
		}
		if !e.now().Before(until) || !e.client.IsConnected() || !e.client.IsLoggedIn() {
			return fmt.Errorf("connected paired metadata observer required")
		}
		actualPN, actualLID := e.identity()
		if actualPN.ToNonAD() != self || actualLID.ToNonAD() != lid {
			return fmt.Errorf("metadata observer identity changed")
		}
		_, hash, err := e.config.GroupMetadataScope()
		if err != nil || hash != scopeHash {
			return fmt.Errorf("group metadata scope changed")
		}
		return nil
	}
	if err := current(); err != nil {
		return nil, err
	}
	result := &GroupMetadata{SelfJIDs: []string{self.String()}, SelfLIDStatus: "unknown", Groups: []GroupRoster{}}
	if lidOK {
		result.SelfJIDs = append(result.SelfJIDs, lid.String())
		result.SelfLIDStatus = "known"
	}
	participants := 0
	for _, id := range req.ChatJIDs {
		jid, _ := types.ParseJID(id)
		info, err := e.client.GetGroupInfo(ctx, jid)
		if err != nil {
			return nil, fmt.Errorf("group metadata provider unavailable")
		}
		if err := current(); err != nil {
			return nil, err
		}
		if info == nil || info.JID != jid || len(info.Participants) > 1024 || info.ParticipantCount > 0 && info.ParticipantCount != len(info.Participants) {
			return nil, fmt.Errorf("group metadata roster incomplete or oversized")
		}
		participants += len(info.Participants)
		if participants > 4096 {
			return nil, fmt.Errorf("group metadata response too large")
		}
		group := GroupRoster{ChatJID: id, ParticipantCount: len(info.Participants), Participants: []GroupMember{}}
		for _, p := range info.Participants {
			aliases := map[string]types.JID{}
			var pn, memberLID types.JID
			for _, candidate := range []types.JID{p.JID, p.PhoneNumber, p.LID} {
				alias, ok := personalAlias(candidate)
				if !ok {
					continue
				}
				if alias.Server == types.DefaultUserServer {
					if !pn.IsEmpty() && pn != alias {
						return nil, fmt.Errorf("conflicting provider member aliases")
					}
					pn = alias
				}
				if alias.Server == types.HiddenUserServer {
					if !memberLID.IsEmpty() && memberLID != alias {
						return nil, fmt.Errorf("conflicting provider member aliases")
					}
					memberLID = alias
				}
				aliases[alias.String()] = alias
			}
			if len(aliases) == 0 {
				return nil, fmt.Errorf("group member identity unavailable")
			}
			if pn.IsEmpty() && !memberLID.IsEmpty() && e.getPN != nil {
				known, lookupErr := e.getPN(ctx, memberLID)
				if err := current(); err != nil {
					return nil, err
				}
				if lookupErr == nil {
					if alias, ok := personalAlias(known); ok && alias.Server == types.DefaultUserServer {
						pn = alias
						aliases[alias.String()] = alias
					}
				}
			}
			if memberLID.IsEmpty() && !pn.IsEmpty() && e.getLID != nil {
				known, lookupErr := e.getLID(ctx, pn)
				if err := current(); err != nil {
					return nil, err
				}
				if lookupErr == nil {
					if alias, ok := personalAlias(known); ok && alias.Server == types.HiddenUserServer {
						memberLID = alias
						aliases[alias.String()] = alias
					}
				}
			}
			member := GroupMember{JIDs: []string{}, PNStatus: "unknown"}
			if !pn.IsEmpty() {
				member.PNStatus = "known"
			}
			for value := range aliases {
				member.JIDs = append(member.JIDs, value)
			}
			sort.Strings(member.JIDs)
			group.Participants = append(group.Participants, member)
		}
		result.Groups = append(result.Groups, group)
	}
	if err := current(); err != nil {
		return nil, err
	}
	result.ObservedAtMS = e.now().UnixMilli()
	data, err := json.Marshal(result)
	if err != nil || len(data) > MaxGroupMetadataBytes-1024 {
		return nil, fmt.Errorf("group metadata response too large")
	}
	return result, nil
}
