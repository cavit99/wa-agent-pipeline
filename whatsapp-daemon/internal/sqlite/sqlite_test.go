package sqlite

import (
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestOpenPragmasAndImmediateTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fixture.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, test := range []struct {
		name, column string
		want         any
	}{
		{"busy_timeout", "timeout", int64(5000)},
		{"foreign_keys", "foreign_keys", int64(1)},
		{"journal_mode", "journal_mode", "wal"},
	} {
		rows, err := db.Query("pragma " + test.name)
		if err != nil || len(rows) != 1 || rows[0][test.column] != test.want {
			t.Fatalf("pragma %s = %v, %v, want %v", test.name, rows, err, test.want)
		}
	}
	if err := db.ExecScript(`create table fixture (id integer primary key, value text);
		insert into fixture values (1, 'initial');`); err != nil {
		t.Fatal(err)
	}

	other, err := sql.Open("sqlite", FileDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	other.SetMaxOpenConns(1)
	if _, err := other.Exec("pragma busy_timeout = 0"); err != nil {
		t.Fatal(err)
	}

	aborted := errors.New("abort fixture transaction")
	err = db.WithTx(func() error {
		if _, err := other.Exec("insert into fixture values (2, 'other')"); err == nil || !strings.Contains(err.Error(), "SQLITE_BUSY") {
			t.Fatalf("other writer should be blocked before first transactional write: %v", err)
		}
		if err := db.ExecTx("update fixture set value = ? where id = ?", "uncommitted", 1); err != nil {
			return err
		}
		rows, err := db.QueryTx("select id, value, 1.25 as real_value, x'0102' as blob, null as missing from fixture")
		want := []map[string]any{{"id": int64(1), "value": "uncommitted", "real_value": 1.25, "blob": []byte{1, 2}, "missing": nil}}
		if err != nil || !reflect.DeepEqual(rows, want) {
			t.Fatalf("QueryTx = %#v, %v, want %#v", rows, err, want)
		}
		return aborted
	})
	if !errors.Is(err, aborted) {
		t.Fatalf("WithTx = %v, want %v", err, aborted)
	}
	rows, err := db.Query("select value from fixture")
	if err != nil || !reflect.DeepEqual(rows, []map[string]any{{"value": "initial"}}) {
		t.Fatalf("after rollback: got %v, %v", rows, err)
	}
}
