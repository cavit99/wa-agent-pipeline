package listener

import (
	"context"
	"time"

	"openclaw/whatsapp-daemon/internal/config"
	"openclaw/whatsapp-daemon/internal/health"
	"openclaw/whatsapp-daemon/internal/writer"
)

type Store interface {
	Write(context.Context, writer.Event) (writer.Result, error)
}

type ChangeSignal struct {
	ChatJID   string
	NoiseOnly bool
}

type Handler struct {
	Config      *config.Manager
	Store       Store
	Log         *health.Logger
	Status      *health.Status
	OnCommitted func(string)
	OnChange    func(ChangeSignal)
	WithCapture func(func() error) error
}

func (h *Handler) Handle(ctx context.Context, ev writer.Event) (bool, error) {
	accepted, _, err := h.HandleResult(ctx, ev)
	return accepted, err
}

func (h *Handler) HandleResult(ctx context.Context, ev writer.Event) (bool, writer.Result, error) {
	var accepted bool
	var res writer.Result
	commit := func() error {
		return h.Config.WithGroup(ev.ChatJID, func(g config.Group, ok bool) error {
			ev, _, accepted = h.applyGroupPolicy(ev, g, ok)
			if !accepted {
				return nil
			}
			var err error
			res, err = h.Store.Write(ctx, ev)
			return err
		})
	}
	var err error
	if h.WithCapture != nil {
		err = h.WithCapture(commit)
	} else {
		err = commit()
	}
	if !accepted {
		return false, writer.Result{}, err
	}
	if err != nil {
		if len(ev.MediaBytes) > 0 && h.Status != nil {
			h.Status.MediaFailure(time.Now())
		}
		if h.Log != nil {
			h.Log.Printf("message_write_failed chat_jid=%s msg_id=%s error=%q", ev.ChatJID, ev.MsgID, err.Error())
		}
		return true, writer.Result{}, err
	}
	if h.Status != nil {
		h.Status.MessageAt(time.Now())
	}
	if res.Inserted || res.Updated {
		h.NotifyCommitted(ev, false)
	}
	if h.Log != nil {
		h.Log.Printf("message_ingested chat_jid=%s msg_id=%s db_id=%s inserted=%t updated=%t media=%t",
			ev.ChatJID, ev.MsgID, res.ID, res.Inserted, res.Updated, res.MediaPath != "")
	}
	return true, res, nil
}

func (h *Handler) NotifyCommitted(ev writer.Event, noiseOnly bool) {
	if h.OnChange != nil {
		h.OnChange(ChangeSignal{
			ChatJID:   ev.ChatJID,
			NoiseOnly: noiseOnly || ev.NoiseOnly || ev.FromMe || writer.IsNoiseMessageType(ev.MessageType),
		})
	}
	if h.OnCommitted != nil {
		h.OnCommitted(ev.ChatJID)
	}
}

func (h *Handler) ApplyPolicy(ev writer.Event) (writer.Event, config.Group, bool) {
	g, ok := h.Config.Group(ev.ChatJID)
	return h.applyGroupPolicy(ev, g, ok)
}

func (h *Handler) applyGroupPolicy(ev writer.Event, g config.Group, ok bool) (writer.Event, config.Group, bool) {
	if !ok {
		if h.Log != nil {
			h.Log.Printf("message_dropped_disallowed chat_jid=%s msg_id=%s", ev.ChatJID, ev.MsgID)
		}
		return ev, config.Group{}, false
	}
	if !g.AdmitsTimestamp(ev.Timestamp) {
		return ev, g, false
	}
	ev.ChatLabel = g.Label
	if !g.IngestText {
		ev.Text = ""
		ev.ProviderContext = nil
	}
	if !g.IngestMediaMetadata {
		ev.MediaType = ""
		ev.MediaTitle = ""
		ev.MediaPath = ""
		ev.MediaURL = ""
		ev.MediaSize = 0
	}
	if !g.CopyMedia {
		ev.MediaBytes = nil
		ev.MediaRequest = nil
	}
	return ev, g, true
}
