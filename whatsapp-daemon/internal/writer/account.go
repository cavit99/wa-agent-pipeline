package writer

import (
	"errors"
	"time"
)

// BindAccount marks an isolated archive with its exact provider account. A
// legacy archive with existing rows cannot be relabelled as a new account.
func (w *Writer) BindAccount(account string) error {
	return w.db.WithTx(func() error {
		if err := w.db.ExecTx("create table if not exists whatsapp_capture_account (id integer primary key check(id=1), account text not null)"); err != nil {
			return err
		}
		rows, err := w.db.QueryTx("select account from whatsapp_capture_account where id=1")
		if err != nil {
			return err
		}
		if len(rows) == 1 {
			if rows[0]["account"] != account {
				return errors.New("archive belongs to a different WhatsApp account")
			}
			return nil
		}
		existing, err := w.db.QueryTx("select id from whatsapp_messages limit 1")
		if err != nil {
			return err
		}
		if len(existing) != 0 {
			return errors.New("an existing unbound WhatsApp archive cannot be adopted")
		}
		return w.db.ExecTx("insert into whatsapp_capture_account(id, account) values(1, ?)", account)
	})
}

// BeginHistory leaves durable evidence of an interrupted sync even when a later
// write fails. These receipts carry counts and timing only.
func (w *Writer) BeginHistory(kind string) (int64, error) {
	var id int64
	err := w.db.WithTx(func() error {
		if err := w.db.ExecTx(`create table if not exists whatsapp_capture_history (
			id integer primary key, kind text not null, started_at integer not null,
			finished_at integer, status text not null, captured integer, gaps integer)`); err != nil {
			return err
		}
		rows, err := w.db.QueryTx("insert into whatsapp_capture_history(kind, started_at, status) values(?, ?, 'incomplete') returning id", kind, time.Now().Unix())
		if err == nil {
			id = rows[0]["id"].(int64)
		}
		return err
	})
	return id, err
}

func (w *Writer) FinishHistory(id int64, captured, gaps int, complete bool) error {
	status := "incomplete"
	if complete && gaps == 0 {
		status = "retained"
	}
	return w.db.Exec("update whatsapp_capture_history set finished_at=?, status=?, captured=?, gaps=? where id=?", time.Now().Unix(), status, captured, gaps, id)
}
