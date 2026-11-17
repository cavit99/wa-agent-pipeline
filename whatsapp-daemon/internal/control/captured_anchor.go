package control

import (
	"fmt"
	"strings"
	"time"
	"unicode"

	"go.mau.fi/whatsmeow/types"

	"openclaw/whatsapp-daemon/internal/backfill"
	"openclaw/whatsapp-daemon/internal/config"
)

// Operator-supplied header metadata is not a reconstructed provider event.
// Only server-returned history traverses normal ingestion and the group cutoff.
func validateCapturedAnchor(req Request, group config.Group, now time.Time) error {
	a := req.CapturedAnchor
	if a == nil {
		return nil
	}
	if req.Op != OpBackfill || req.AnchorMsgID != "" || req.BeforeUnix != 0 || req.Tenant == "" ||
		len(group.Tenants) != 1 || !group.HasTenant(req.Tenant) || group.JID != req.ChatJID || a.ChatJID != req.ChatJID ||
		req.Limit < 1 || req.Limit > backfill.DefaultChunkSize {
		return fmt.Errorf("captured anchor requires one exact allowlisted tenant and no local anchor selectors")
	}
	start, err := time.Parse(time.RFC3339, group.StartAt)
	if err != nil || a.Timestamp < start.Unix() || a.Timestamp > now.Unix() {
		return fmt.Errorf("captured anchor is outside the configured capture window")
	}
	if a.MsgID == "" || len(a.MsgID) > 128 || strings.IndexFunc(a.MsgID, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return fmt.Errorf("captured anchor requires a bounded provider message id")
	}
	chat, err := types.ParseJID(a.ChatJID)
	if err != nil || chat.Server != types.GroupServer || chat.User == "" {
		return fmt.Errorf("captured anchor requires an exact group identity")
	}
	_, err = providerSender(a.SenderJID)
	return err
}

func providerSender(value string) (types.JID, error) {
	sender, err := types.ParseJID(value)
	if err != nil || sender.User == "" || (sender.Server != types.DefaultUserServer && sender.Server != types.HiddenUserServer) ||
		strings.TrimSpace(value) != value || sender.String() != value {
		return types.JID{}, fmt.Errorf("captured anchor requires an exact provider sender identity")
	}
	return sender, nil
}

func capturedProviderAnchor(a Anchor, self, selfLID types.JID) (backfill.Anchor, error) {
	sender, err := providerSender(a.SenderJID)
	if err != nil {
		return backfill.Anchor{}, err
	}
	if self.User == "" || self.Server != types.DefaultUserServer {
		return backfill.Anchor{}, fmt.Errorf("captured anchor requires the current paired daemon identity")
	}
	fromSelf := sender.ToNonAD() == self.ToNonAD() || !selfLID.IsEmpty() && sender.ToNonAD() == selfLID.ToNonAD()
	if fromSelf != a.FromMe {
		return backfill.Anchor{}, fmt.Errorf("captured anchor sender does not match from_me and the current daemon")
	}
	anchor := backfill.Anchor{ChatJID: a.ChatJID, MsgID: a.MsgID, SenderJID: a.SenderJID, Timestamp: a.Timestamp, FromMe: a.FromMe}
	if _, err := anchor.MessageInfo(); err != nil {
		return backfill.Anchor{}, err
	}
	return anchor, nil
}
