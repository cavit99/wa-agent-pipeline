package watch

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"openclaw/whatsapp-daemon/internal/control"
)

func TestBatchChangesCoalescesUntilQuiet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out, events, _ := startBatcher(t, 3*time.Second, 10*time.Second)
		start := time.Now()
		events <- change("b@g.us")
		time.Sleep(time.Second)
		events <- change("a@g.us")
		time.Sleep(time.Second)
		events <- change("b@g.us")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		checkNoBatch(t, out)
		time.Sleep(time.Second)
		synctest.Wait()
		checkBatch(t, out, start.Add(5*time.Second), 3, "a@g.us", "b@g.us")
		time.Sleep(10 * time.Second)
		synctest.Wait()
		checkNoBatch(t, out)
	})
}

func TestBatchChangesFlushesAtMaxWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out, events, _ := startBatcher(t, 3*time.Second, 5*time.Second)
		start := time.Now()
		for range 4 {
			events <- change("a@g.us")
			time.Sleep(time.Second)
		}
		synctest.Wait()
		checkNoBatch(t, out)
		time.Sleep(time.Second)
		synctest.Wait()
		checkBatch(t, out, start.Add(5*time.Second), 4, "a@g.us")

		events <- change("b@g.us")
		time.Sleep(3 * time.Second)
		synctest.Wait()
		checkBatch(t, out, start.Add(8*time.Second), 1, "b@g.us")
	})
}

func TestBatchChangesIgnoresReadyAndCancelsPendingTimers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out, events, stop := startBatcher(t, time.Second, 2*time.Second)
		events <- control.Event{Event: "ready", Chats: []string{"a@g.us"}}
		events <- control.Event{Event: "changed"}
		time.Sleep(3 * time.Second)
		events <- change("a@g.us")
		stop()
		checkNoBatch(t, out)
	})
}

func TestRunReconnectsAndKeepsPendingBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		first, peer1 := net.Pipe()
		defer peer1.Close()
		second, peer2 := net.Pipe()
		defer peer2.Close()
		conns := make(chan net.Conn, 2)
		conns <- first
		conns <- second
		out := make(batchOutput, 10)
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, Options{Tenant: "family", SocketPath: "example.sock", Debounce: 3 * time.Second, MaxWait: 10 * time.Second,
				Out: out, dialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
					if network != "unix" || address != "example.sock" {
						t.Errorf("dialed %s %s", network, address)
					}
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case conn := <-conns:
						return conn, nil
					}
				}})
		}()
		ready := control.Event{Event: "ready", Chats: []string{"a@g.us", "b@g.us"}}
		acceptWatch(t, peer1, ready)
		time.Sleep(10 * time.Second)
		sendEvent(t, peer1, change("a@g.us"))
		synctest.Wait()
		checkNoBatch(t, out)
		_ = peer1.Close()
		reconnected := time.Now().Add(time.Second)
		acceptWatch(t, peer2, ready)
		if got := time.Now(); !got.Equal(reconnected) {
			t.Fatalf("reconnected at %s, want %s", got, reconnected)
		}
		sendEvent(t, peer2, change("b@g.us"))
		time.Sleep(3 * time.Second)
		synctest.Wait()
		checkBatch(t, out, reconnected.Add(3*time.Second), 2, "a@g.us", "b@g.us")
		time.Sleep(10 * time.Second)
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		checkNoBatch(t, out)
	})
}

func TestRunReturnsSubscriptionRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer peer.Close()
		done := make(chan error, 1)
		out := make(batchOutput, 10)
		go func() {
			done <- Run(context.Background(), Options{Tenant: "family", Out: out,
				dialContext: func(context.Context, string, string) (net.Conn, error) { return conn, nil }})
		}()
		acceptWatch(t, peer, control.Event{Event: control.EventDone, Verdict: control.VerdictError, Reason: "unknown tenant"})
		if err := <-done; err == nil || !strings.Contains(err.Error(), "unknown tenant") {
			t.Fatalf("watch ended with %v", err)
		}
		checkNoBatch(t, out)
	})
}

type batchOutput chan string

func (out batchOutput) Write(data []byte) (int, error) {
	out <- string(data)
	return len(data), nil
}

func startBatcher(t *testing.T, debounce, maxWait time.Duration) (batchOutput, chan control.Event, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := make(batchOutput, 10)
	events := make(chan control.Event)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := batchChanges(ctx, Options{Tenant: "family", Debounce: debounce, MaxWait: maxWait, Out: out}, events); err != nil {
			t.Error(err)
		}
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return out, events, stop
}

func change(jid string) control.Event {
	return control.Event{Event: "changed", Chats: []string{jid}}
}

func checkNoBatch(t *testing.T, out batchOutput) {
	t.Helper()
	select {
	case line := <-out:
		t.Fatalf("unexpected batch: %q", line)
	default:
	}
}

func checkBatch(t *testing.T, out batchOutput, at time.Time, count int, chats ...string) {
	t.Helper()
	var line string
	select {
	case line = <-out:
	default:
		t.Fatal("expected batch was not emitted")
	}
	var got batch
	if strings.Count(line, "\n") != 1 || !strings.HasSuffix(line, "\n") || json.Unmarshal([]byte(line), &got) != nil {
		t.Fatalf("expected one JSON line, got %q", line)
	}
	if got.Event != "batch" || got.Tenant != "family" || got.Count != count || got.At != at.UTC().Format(time.RFC3339) || !slices.Equal(got.Chats, chats) {
		t.Fatalf("unexpected batch %+v, want %d events for %v at %s", got, count, chats, at)
	}
}

func acceptWatch(t *testing.T, conn net.Conn, response control.Event) {
	t.Helper()
	var req control.Request
	if err := json.NewDecoder(conn).Decode(&req); err != nil || req.Op != control.OpWatchTenant || req.Tenant != "family" {
		t.Fatalf("unexpected subscription: %+v, %v", req, err)
	}
	sendEvent(t, conn, response)
}

func sendEvent(t *testing.T, conn net.Conn, event control.Event) {
	t.Helper()
	if err := json.NewEncoder(conn).Encode(event); err != nil {
		t.Fatal(err)
	}
}
