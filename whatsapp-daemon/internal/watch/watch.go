package watch

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"time"

	"openclaw/whatsapp-daemon/internal/control"
)

type Options struct {
	Tenant     string
	SocketPath string
	Debounce   time.Duration
	MaxWait    time.Duration
	Out        io.Writer

	dialContext func(context.Context, string, string) (net.Conn, error)
}

func Run(ctx context.Context, opts Options) error {
	opts.Tenant = strings.TrimSpace(opts.Tenant)
	if opts.Tenant == "" {
		return fmt.Errorf("watch requires --tenant <name>")
	}
	if opts.Debounce < 0 || opts.MaxWait < opts.Debounce {
		return fmt.Errorf("watch requires 0 <= --debounce <= --max-wait")
	}
	if opts.Out == nil {
		opts.Out = io.Discard
	}
	if opts.dialContext == nil {
		dialer := net.Dialer{Timeout: control.DefaultDialTimeout}
		opts.dialContext = dialer.DialContext
	}

	ctx, cancel := context.WithCancel(ctx)
	events := make(chan control.Event)
	done := make(chan error, 1)
	go func() {
		done <- streamChanges(ctx, opts, events)
		close(events)
	}()
	err := batchChanges(ctx, opts, events)
	cancel()
	streamErr := <-done
	if err != nil {
		return err
	}
	return streamErr
}

func streamChanges(ctx context.Context, opts Options, events chan<- control.Event) error {
	const minBackoff, maxBackoff = time.Second, 30 * time.Second
	backoff := minBackoff
	for ctx.Err() == nil {
		conn, err := opts.dialContext(ctx, "unix", opts.SocketPath)
		if err == nil {
			ready, err := readChanges(ctx, conn, opts.Tenant, events)
			if err != nil {
				return err
			}
			if ready {
				backoff = minBackoff
			}
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		backoff = min(2*backoff, maxBackoff)
	}
	return nil
}

func readChanges(ctx context.Context, conn net.Conn, tenant string, events chan<- control.Event) (bool, error) {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(control.DefaultDialTimeout))
	if err := json.NewEncoder(conn).Encode(control.Request{Op: control.OpWatchTenant, Tenant: tenant}); err != nil {
		return false, nil
	}
	dec := json.NewDecoder(conn)
	ready := false
	for {
		var event control.Event
		if err := dec.Decode(&event); err != nil {
			return ready, nil
		}
		switch event.Event {
		case control.EventDone:
			if event.Verdict == control.VerdictError {
				return ready, fmt.Errorf("watch_tenant rejected: %s", event.Reason)
			}
			return ready, nil
		case "ready":
			ready = true
			_ = conn.SetDeadline(time.Time{})
		case "changed":
			if !ready {
				continue
			}
			select {
			case <-ctx.Done():
				return ready, nil
			case events <- event:
			}
		}
	}
}

type batch struct {
	Event  string   `json:"event"`
	Tenant string   `json:"tenant"`
	Chats  []string `json:"chats"`
	Count  int      `json:"count"`
	At     string   `json:"at"`
}

func batchChanges(ctx context.Context, opts Options, events <-chan control.Event) error {
	quiet, deadline := time.NewTimer(opts.Debounce), time.NewTimer(opts.MaxWait)
	quiet.Stop()
	deadline.Stop()
	defer quiet.Stop()
	defer deadline.Stop()

	out := bufio.NewWriter(opts.Out)
	enc := json.NewEncoder(out)
	chats := make(map[string]struct{})
	count := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case event, ok := <-events:
			if !ok {
				return nil
			}
			if event.Event != "changed" || len(event.Chats) == 0 {
				continue
			}
			if count == 0 {
				deadline.Reset(opts.MaxWait)
			}
			quiet.Reset(opts.Debounce)
			for _, jid := range event.Chats {
				chats[jid] = struct{}{}
			}
			count++
			continue
		case <-quiet.C:
		case <-deadline.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		quiet.Stop()
		deadline.Stop()
		jids := make([]string, 0, len(chats))
		for jid := range chats {
			jids = append(jids, jid)
		}
		sort.Strings(jids)
		if err := enc.Encode(batch{Event: "batch", Tenant: opts.Tenant, Chats: jids, Count: count, At: time.Now().UTC().Format(time.RFC3339)}); err != nil {
			return fmt.Errorf("write watch batch: %w", err)
		}
		if err := out.Flush(); err != nil {
			return fmt.Errorf("flush watch batch: %w", err)
		}
		clear(chats)
		count = 0
	}
}
