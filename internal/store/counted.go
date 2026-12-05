package store

import (
	"context"
	"database/sql"
	"sync/atomic"
)

// countedDB is the store's database handle. Every statement or transaction
// the store starts goes through one of its methods, and each bumps the
// counter that Store.Queries reports. A transaction counts once, when it
// begins, not once per statement in it.
type countedDB struct {
	*sql.DB
	n *atomic.Uint64
}

func (d *countedDB) Query(query string, args ...any) (*sql.Rows, error) {
	d.n.Add(1)
	return d.DB.Query(query, args...)
}

func (d *countedDB) QueryRow(query string, args ...any) *sql.Row {
	d.n.Add(1)
	return d.DB.QueryRow(query, args...)
}

func (d *countedDB) Exec(query string, args ...any) (sql.Result, error) {
	d.n.Add(1)
	return d.DB.Exec(query, args...)
}

func (d *countedDB) Begin() (*sql.Tx, error) {
	d.n.Add(1)
	return d.DB.Begin()
}

func (d *countedDB) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	d.n.Add(1)
	return d.DB.BeginTx(ctx, opts)
}

// Queries is the number of statements and transactions the store has run
// since it opened, for tests that bound a quiet period's work. It is counted
// where the store reaches the database: each Query, QueryRow, Exec and Begin
// on its handle counts one, and so does the prepared Committed read; the
// statements inside a transaction do not count again. It is a single atomic
// add per call.
func (s *Store) Queries() uint64 { return s.queries.Load() }
