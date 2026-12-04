// Package store is a node's durable state: signed object versions, committed
// generations, request outcomes and the local bookkeeping tables, in SQLite
// (modernc.org/sqlite, no cgo), fronted by a crash-recovery journal.
//
// Every change goes through one path, Store.Commit: the transition is
// appended to journal.log and fsynced (the commit point), then applied to the
// database in one transaction that also advances meta.journal_applied. If the
// process dies in between, the next Open replays the journal from
// journal_applied and the transition happens exactly once.
//
// The package also owns schema migrations with a rollback guard
// (meta.min_reader), snapshots (VACUUM INTO) and restore of a snapshot with
// journal replay.
package store
