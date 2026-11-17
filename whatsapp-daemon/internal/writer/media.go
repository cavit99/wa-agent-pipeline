package writer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

type MediaFileError struct{ Err error }

func (e *MediaFileError) Error() string { return "persist media file: " + e.Err.Error() }
func (e *MediaFileError) Unwrap() error { return e.Err }

type MediaWork struct {
	ID, Version, RunID string
	Request            []byte
	Event              Event
	Attempts           int64
}

func mediaVersion(ev Event) string {
	if len(ev.MediaRequest) == 0 {
		return ""
	}
	// Only sanitized download fields and attachment metadata enter this identity.
	identity := ev.MediaDigest
	if len(identity) == 0 {
		identity = ev.MediaRequest
	}
	body, _ := json.Marshal(struct {
		Content                []byte
		Type, Title, Extension string
	}{identity, ev.MediaType, ev.MediaTitle, ev.MediaExt})
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func (w *Writer) enqueueMediaTx(id, runID string, ev Event, version string, changed bool, now int64) error {
	if len(ev.MediaRequest) == 0 {
		// A later text-only version or disabled media policy cancels stale work.
		if err := w.db.ExecTx("delete from whatsapp_media_work where message_id=?", id); err != nil {
			return err
		}
		return w.db.ExecTx(`update whatsapp_messages set media_local_path=case when media_request_version is not null then null else media_local_path end,
   media_hydrated_at=case when media_request_version is not null then null else media_hydrated_at end,
   media_hydration_status=case when media_request_version is not null then ? else media_hydration_status end,
   media_request_version=null where id=?`, nullEmpty(ev.MediaHydrationStatus), id)
	}
	if !changed {
		// A refreshed provider URL/key may update retry work without changing
		// attachment identity or requeueing a completed generation.
		return w.db.ExecTx("update whatsapp_media_work set request=? where message_id=? and version=?", ev.MediaRequest, id, version)
	}
	ev.MediaBytes = nil
	body, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	if err = w.db.ExecTx(`update whatsapp_messages set media_request_version=?,media_local_path=null,
  media_hydrated_at=null,media_surfaced_at=null where id=?`, version, id); err != nil {
		return err
	}
	return w.db.ExecTx(`insert into whatsapp_media_work(message_id,version,request,event_json,run_id,attempts,next_attempt_at)
 values(?,?,?,?,?,0,?) on conflict(message_id) do update set version=excluded.version,
 request=excluded.request,event_json=excluded.event_json,run_id=excluded.run_id,attempts=0,next_attempt_at=excluded.next_attempt_at`, id, version, ev.MediaRequest, string(body), runID, now)
}

func (w *Writer) PendingMedia(ctx context.Context) ([]MediaWork, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := w.db.Query(`select message_id,version,request,event_json,run_id,attempts from whatsapp_media_work
 where next_attempt_at<=? order by next_attempt_at,message_id limit 1`, w.now().Unix())
	if err != nil {
		return nil, err
	}
	var jobs []MediaWork
	for _, r := range rows {
		j := MediaWork{ID: r["message_id"].(string), Version: r["version"].(string), RunID: r["run_id"].(string), Attempts: r["attempts"].(int64)}
		if err = json.Unmarshal([]byte(r["event_json"].(string)), &j.Event); err != nil {
			return nil, fmt.Errorf("invalid durable media work: %w", err)
		}
		switch value := r["request"].(type) {
		case []byte:
			j.Request = value
		case string:
			j.Request = []byte(value)
		default:
			return nil, fmt.Errorf("invalid durable media request")
		}
		jobs = append(jobs, j)
	}
	return jobs, nil
}

func (w *Writer) currentMediaTx(job MediaWork, exactRequest bool) (bool, error) {
	query := `select m.media_request_version from whatsapp_messages m join whatsapp_media_work j
 on j.message_id=m.id where m.id=? and j.version=?`
	args := []any{job.ID, job.Version}
	if exactRequest {
		query += " and j.request=?"
		args = append(args, job.Request)
	}
	rows, err := w.db.QueryTx(query, args...)
	return len(rows) == 1 && rows[0]["media_request_version"] == job.Version, err
}

// CompleteMedia never rewrites the canonical text and cannot attach a stale
// generation's bytes to a newer edit. Network I/O happens before this call.
func (w *Writer) CompleteMedia(ctx context.Context, job MediaWork, body []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	changed := false
	err := w.db.WithTx(func() error {
		current, err := w.currentMediaTx(job, false)
		if err != nil || !current {
			return err
		}
		ev := job.Event
		ev.MediaBytes = body
		// Generation-specific names preserve the old attachment on a failed commit.
		ev.MsgID = ev.MsgID + "-" + job.Version
		path, err := w.writeMedia(ev)
		if err != nil {
			return &MediaFileError{Err: err}
		}
		if err = w.db.ExecTx(`update whatsapp_messages set media_local_path=?,media_hydrated_at=?,
   media_hydration_status='ok',media_hydration_attempts=media_hydration_attempts+1,
   media_surfaced_at=null,ingested_at=? where id=?`, path, w.now().Unix(), w.now().Unix(), job.ID); err != nil {
			return err
		}
		if err = w.db.ExecTx("update whatsapp_ingest_runs set media_copied=media_copied+1 where run_id=?", job.RunID); err != nil {
			return err
		}
		if err = w.db.ExecTx("delete from whatsapp_media_work where message_id=? and version=?", job.ID, job.Version); err != nil {
			return err
		}
		changed = true
		return nil
	})
	return changed, err
}

// DeferMedia retains recoverable requests across restart; permanent failures or
// revoked policy retire only this exact request, keeping its canonical record.
func (w *Writer) DeferMedia(ctx context.Context, job MediaWork, code string, permanent bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	changed := false
	err := w.db.WithTx(func() error {
		current, err := w.currentMediaTx(job, true)
		if err != nil || !current {
			return err
		}
		if err = w.db.ExecTx(`update whatsapp_messages set media_hydration_status=?,
   media_hydration_attempts=media_hydration_attempts+1,ingested_at=? where id=?`, code, w.now().Unix(), job.ID); err != nil {
			return err
		}
		if permanent {
			err = w.db.ExecTx("delete from whatsapp_media_work where message_id=? and version=?", job.ID, job.Version)
		} else {
			delay := time.Second * 30
			for n := int64(0); n < job.Attempts && delay < 5*time.Minute; n++ {
				delay *= 2
			}
			if delay > 5*time.Minute {
				delay = 5 * time.Minute
			}
			err = w.db.ExecTx("update whatsapp_media_work set attempts=attempts+1,next_attempt_at=? where message_id=? and version=?", w.now().Add(delay).Unix(), job.ID, job.Version)
		}
		changed = err == nil
		return err
	})
	return changed, err
}
