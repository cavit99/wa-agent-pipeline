package sqlite

import (
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"sync"

	_ "modernc.org/sqlite"
)

type DB struct {
	mu sync.Mutex
	db *sql.DB
	tx *sql.Tx // Used only by the callback passed to WithTx, with mu held.
}

// FileDSN encodes a filename and configures the pragmas shared by all stores.
func FileDSN(path string) string {
	filename := url.URL{Path: filepath.ToSlash(path)}
	return "file:" + filename.EscapedPath() + "?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
}

func Open(path string) (*DB, error) {
	db, err := sql.Open("sqlite", FileDSN(path)+"&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &DB{db: db}, nil
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.db.Close()
}

func (db *DB) ExecScript(script string) error {
	return db.Exec(script)
}

func (db *DB) Exec(query string, args ...any) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	_, err := db.db.Exec(query, args...)
	return err
}

func (db *DB) Query(query string, args ...any) ([]map[string]any, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return collectRows(db.db.Query(query, args...))
}

// WithTx serializes the callback with other DB operations and starts a
// BEGIN IMMEDIATE transaction via the driver's _txlock setting.
func (db *DB) WithTx(fn func() error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	tx, err := db.db.Begin()
	if err != nil {
		return err
	}
	db.tx = tx
	defer func() {
		db.tx = nil
		_ = tx.Rollback()
	}()
	if err := fn(); err != nil {
		return err
	}
	return tx.Commit()
}

func (db *DB) ExecTx(query string, args ...any) error {
	if db.tx == nil {
		return fmt.Errorf("ExecTx requires a WithTx callback")
	}
	_, err := db.tx.Exec(query, args...)
	return err
}

func (db *DB) QueryTx(query string, args ...any) ([]map[string]any, error) {
	if db.tx == nil {
		return nil, fmt.Errorf("QueryTx requires a WithTx callback")
	}
	return collectRows(db.tx.Query(query, args...))
}

func collectRows(rows *sql.Rows, err error) ([]map[string]any, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	values := make([]any, len(columns))
	dests := make([]any, len(columns))
	for i := range values {
		dests[i] = &values[i]
	}
	var result []map[string]any
	for rows.Next() {
		if err := rows.Scan(dests...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(columns))
		for i, column := range columns {
			row[column] = values[i]
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
