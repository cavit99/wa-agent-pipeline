package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"github.com/mdp/qrterminal/v3"
	"go.mau.fi/whatsmeow"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"openclaw/whatsapp-daemon/internal/writer"
)

var accountJID = regexp.MustCompile(`^[1-9][0-9]{4,14}@s\.whatsapp\.net$`)

func ValidAccount(account string) bool { return accountJID.MatchString(account) }

func matchesAccount(jid *types.JID, expected string) bool {
	return jid != nil && ValidAccount(expected) && jid.ToNonAD().String() == expected
}

func pairInPlace(ctx context.Context, client *whatsmeow.Client, fatal <-chan error, report func(string, time.Duration) error) error {
	pairCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	qrs, err := client.GetQRChannel(pairCtx)
	if err != nil {
		return err
	}
	if err := client.ConnectContext(ctx); err != nil {
		return err
	}
	for {
		select {
		case <-pairCtx.Done():
			return pairCtx.Err()
		case err := <-fatal:
			return err
		case qr, ok := <-qrs:
			if !ok {
				return errors.New("pairing ended before a linked device was confirmed")
			}
			switch qr.Event {
			case whatsmeow.QRChannelEventCode:
				if report != nil {
					if err := report(qr.Code, qr.Timeout); err != nil {
						return err
					}
				} else {
					fmt.Fprintln(os.Stdout, "Scan from the intended WhatsApp account's Linked Devices screen.")
					qrterminal.GenerateHalfBlock(qr.Code, qrterminal.L, os.Stdout)
				}
			case whatsmeow.QRChannelSuccess.Event:
				if report == nil {
					fmt.Fprintln(os.Stdout, "WhatsApp linked. This process will continue capturing the registered groups.")
				}
				return nil
			default:
				if qr.Error != nil {
					return fmt.Errorf("WhatsApp pairing: %w", qr.Error)
				}
				return fmt.Errorf("WhatsApp pairing ended: %s", qr.Event)
			}
		}
	}
}

type historyReceipts interface {
	BeginHistory(string) (int64, error)
	FinishHistory(int64, int, int, bool) error
}

func persistScopedHistory(ctx context.Context, client *whatsmeow.Client, opts Options, evt *events.HistorySync, fatal chan<- error) bool {
	save := func() error {
		if !matchesAccount(client.Store.ID, opts.Account) {
			return errors.New("history arrived before account verification")
		}
		receipts, ok := opts.Handler.Store.(historyReceipts)
		if !ok {
			return errors.New("missing history receipt store")
		}
		id, err := receipts.BeginHistory(historySyncType(evt))
		if err != nil {
			return err
		}
		stats := handleHistorySync(ctx, client, opts, evt)
		gaps := stats.ParseErrors + stats.WriteFailures
		complete := !stats.Interrupted && evt != nil && evt.Data != nil
		if err := receipts.FinishHistory(id, stats.RowsInserted+stats.RowsUpdated, gaps, complete); err != nil {
			return err
		}
		if (gaps != 0 || !complete) && opts.Log != nil {
			opts.Log.Printf("history_sync_incomplete failed_messages=%d", gaps)
		}
		if stats.WriteFailures != 0 {
			return fmt.Errorf("history sync incomplete (%d failed messages)", gaps)
		}
		return nil
	}
	if err := save(); err != nil {
		select {
		case fatal <- err:
		default:
		}
		return false
	}
	return true
}

// Capture provider events as evidence. An edit gets its own stable storage key
// so a late copy of the original can't erase it or replace the original bytes.
func markScopedContent(ev *writer.Event, media *whatsmeow.DownloadableMessage, msg *events.Message) {
	if ev.ProviderContext == nil {
		ev.ProviderContext = &writer.ProviderContext{}
	}
	ctx := ev.ProviderContext
	if msg.Info.IsFromMe {
		ctx.ObserverFromMe = true
	}
	if msg.IsEdit {
		ctx.CaptureKind = "edit"
		ctx.WireMessageID = ev.MsgID
		body, _ := proto.MarshalOptions{Deterministic: true}.Marshal(msg.Message)
		hasher := sha256.New()
		fmt.Fprintf(hasher, "%s\x00%d\x00", ev.MsgID, ev.Timestamp)
		hasher.Write(body)
		ev.MsgID = "edit-" + hex.EncodeToString(hasher.Sum(nil))
		return
	}
	if protocol := msg.Message.GetProtocolMessage(); protocol != nil && protocol.GetType() == waE2E.ProtocolMessage_REVOKE {
		ctx.CaptureKind = "revoke"
		ctx.ReferencedMessageID = protocol.GetKey().GetID()
		ev.MessageType = "revoke"
		return
	}
	if *media == nil && ev.Text == "" {
		ctx.CaptureKind = "unsupported"
		// The metadata marker is retained without blocking unrelated files in
		// the same conversation batch on an impossible download.
		ev.MediaType = ""
		ev.MediaURL = ""
	}
}
