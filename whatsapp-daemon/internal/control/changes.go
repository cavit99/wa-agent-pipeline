package control

import (
	"context"
	"encoding/json"
	"net"
	"sort"
	"sync"
	"time"

	"openclaw/whatsapp-daemon/internal/listener"
)

// Changes carries coalesced wake-ups, not messages. SQLite remains authoritative;
// subscribers reconcile on ready/reconnect and ordinary startup/hourly catch-up.
type Changes struct {
	mu         sync.Mutex
	subs       map[chan struct{}]string
	tenantSubs map[chan string]func(string) bool
}

func (c *Changes) Subscribe(jid string) (<-chan struct{}, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.subs == nil {
		c.subs = make(map[chan struct{}]string)
	}
	ch := make(chan struct{}, 1)
	c.subs[ch] = jid
	return ch, func() { c.mu.Lock(); delete(c.subs, ch); c.mu.Unlock() }
}

func (c *Changes) Notify(jid string) {
	c.NotifyChange(listener.ChangeSignal{ChatJID: jid})
}

func (c *Changes) NotifyChange(signal listener.ChangeSignal) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for ch, selected := range c.subs {
		if selected == signal.ChatJID {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
	if signal.NoiseOnly {
		return
	}
	for ch, matches := range c.tenantSubs {
		if !matches(signal.ChatJID) {
			continue
		}
		select {
		case ch <- signal.ChatJID:
		default:
			// Bound the queue without blocking ingest. A slow watcher reconnects
			// after draining its buffered wake-ups.
			delete(c.tenantSubs, ch)
			close(ch)
		}
	}
}

func (c *Changes) subscribeTenant(matches func(string) bool) (<-chan string, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tenantSubs == nil {
		c.tenantSubs = make(map[chan string]func(string) bool)
	}
	ch := make(chan string, 64)
	c.tenantSubs[ch] = matches
	return ch, func() { c.mu.Lock(); delete(c.tenantSubs, ch); c.mu.Unlock() }
}

func (s *Server) watchTenantChanges(ctx context.Context, conn net.Conn, req Request, enc *json.Encoder) {
	if req.Tenant == "" {
		_ = enc.Encode(doneEvent(VerdictError, "watch_tenant requires tenant"))
		return
	}
	if s.Changes == nil || s.Config == nil {
		_ = enc.Encode(doneEvent(VerdictError, "change subscription unavailable"))
		return
	}
	matches := func(jid string) bool {
		group, ok := s.Config.Group(jid)
		return ok && group.HasTenant(req.Tenant)
	}
	ch, unsubscribe := s.Changes.subscribeTenant(matches)
	defer unsubscribe()
	var jids []string
	for _, group := range s.Config.Groups() {
		if matches(group.JID) {
			jids = append(jids, group.JID)
		}
	}
	if len(jids) == 0 {
		_ = enc.Encode(doneEvent(VerdictError, "unknown tenant or no configured chats"))
		return
	}
	sort.Strings(jids)
	disconnected := make(chan struct{})
	go func() { var next [1]byte; _, _ = conn.Read(next[:]); close(disconnected) }()
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := enc.Encode(Event{Event: "ready", Chats: jids}); err != nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-disconnected:
			return
		case jid, ok := <-ch:
			if !ok {
				return
			}
			if !matches(jid) {
				continue
			}
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := enc.Encode(Event{Event: "changed", Chats: []string{jid}}); err != nil {
				return
			}
		}
	}
}

func (s *Server) watchChanges(ctx context.Context, conn net.Conn, req Request, enc *json.Encoder) {
	if s.Changes == nil || req.Tenant == "" {
		_ = enc.Encode(doneEvent(VerdictError, "change subscription unavailable"))
		return
	}
	ch, unsubscribe := s.Changes.Subscribe(req.ChatJID)
	defer unsubscribe()
	disconnected := make(chan struct{})
	go func() { var next [1]byte; _, _ = conn.Read(next[:]); close(disconnected) }()
	// The live subscription is installed BEFORE ready; a concurrent commit is
	// either observed by the ready snapshot or retained in the coalesced wake.
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := enc.Encode(Event{Event: "ready", Chats: []string{req.ChatJID}}); err != nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-disconnected:
			return
		case <-ch:
			group, ok := s.Config.Group(req.ChatJID)
			if !ok || len(group.Tenants) != 1 || !group.HasTenant(req.Tenant) {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := enc.Encode(Event{Event: "changed", Chats: []string{req.ChatJID}}); err != nil {
				return
			}
		}
	}
}
