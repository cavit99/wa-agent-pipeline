package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"openclaw/whatsapp-daemon/internal/config"
	"openclaw/whatsapp-daemon/internal/writer"
)

type durableMediaStore interface {
	PendingMedia(context.Context) ([]writer.MediaWork, error)
	CompleteMedia(context.Context, writer.MediaWork, []byte) (bool, error)
	DeferMedia(context.Context, writer.MediaWork, string, bool) (bool, error)
}
type mediaDownloader interface {
	Download(context.Context, whatsmeow.DownloadableMessage) ([]byte, error)
}

func runMedia(ctx context.Context, client mediaDownloader, opts Options, store durableMediaStore, wake <-chan struct{}) error {
	for ctx.Err() == nil {
		jobs, err := store.PendingMedia(ctx)
		if err != nil {
			return err
		}
		if len(jobs) > 0 {
			if err = hydrateMedia(ctx, client, opts, store, jobs[0]); err != nil {
				return err
			}
			continue
		}
		timer := time.NewTimer(30 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-wake:
			timer.Stop()
		case <-timer.C:
		}
	}
	return nil
}

func hydrateMedia(ctx context.Context, client mediaDownloader, opts Options, store durableMediaStore, job writer.MediaWork) error {
	changed := false
	hydrated := false
	var err error
	group, allowed := opts.Config.Group(job.Event.ChatJID)
	if !allowed || !group.CopyMedia || !group.AdmitsTimestamp(job.Event.Timestamp) {
		changed, err = store.DeferMedia(ctx, job, "failed: policy disabled", true)
	} else {
		message := &waE2E.Message{}
		if e := proto.Unmarshal(job.Request, message); e != nil {
			return fmt.Errorf("invalid durable media request: %w", e)
		}
		_, media := normalizeMessage(&events.Message{Message: message})
		if media == nil {
			return fmt.Errorf("missing durable media descriptor")
		}
		call, cancel := context.WithTimeout(ctx, 30*time.Second)
		body, downloadErr := client.Download(call, media)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		err = opts.Config.WithGroup(job.Event.ChatJID, func(group config.Group, allowed bool) error {
			if !allowed || !group.CopyMedia || !group.AdmitsTimestamp(job.Event.Timestamp) {
				changed, err = store.DeferMedia(ctx, job, "failed: policy disabled", true)
			} else if downloadErr != nil {
				code := "failed"
				permanent := isExpiredMediaDownload(downloadErr)
				if permanent {
					code = "failed: expired"
				}
				changed, err = store.DeferMedia(ctx, job, code, permanent)
				if opts.Health != nil {
					opts.Health.MediaFailure(time.Now())
				}
				if opts.Log != nil {
					opts.Log.Printf("media_deferred chat_jid=%s msg_id=%s permanent=%t", job.Event.ChatJID, job.Event.MsgID, permanent)
				}
			} else {
				changed, err = store.CompleteMedia(ctx, job, body)
				hydrated = err == nil && changed
				var fileErr *writer.MediaFileError
				if errors.As(err, &fileErr) {
					changed, err = store.DeferMedia(ctx, job, "failed: local media storage", false)
				}
			}
			return err
		})
	}
	if err == nil && changed {
		opts.Handler.NotifyCommitted(job.Event, !hydrated)
	}
	return err
}
