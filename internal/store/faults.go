package store

// Persistence points a Faults hook can crash at. They mark every boundary a
// real crash could fall on.
const (
	PointJournalBeforeWrite    = "journal.before-write" // nothing of the entry is on disk
	PointJournalAfterWrite     = "journal.after-write"  // written, not fsynced
	PointJournalAfterSync      = "journal.after-sync"   // fsynced: the transition is decided
	PointDBBeforeCommit        = "db.before-commit"     // applied in the transaction, not committed
	PointDBAfterCommit         = "db.after-commit"      // committed
	PointCompactBeforeRename   = "compact.before-rename"
	PointCompactAfterRename    = "compact.after-rename" // renamed, parent directory not synced
	PointSnapshotBeforeRename  = "snapshot.before-rename"
	PointSnapshotAfterRename   = "snapshot.after-rename"
	PointRestoreAfterWalRemove = "restore.after-wal-remove"
	PointRestoreAfterCopy      = "restore.after-copy"
	PointRestoreAfterRename    = "restore.after-rename"
	PointRestoreBeforeFinish   = "restore.before-finish" // replayed, meta.restored not yet written
	PointReplayBeforeCommit    = "replay.before-commit"  // an entry applied in its transaction, not committed
	PointReplayAfterCommit     = "replay.after-commit"   // committed, the next entry not yet applied
	PointMigrateBefore         = "migrate.before"
	PointMigrateAfterSnapshot  = "migrate.after-snapshot"
)

// Faults injects crashes for tests. A nil *Faults, or nil fields, do nothing.
// A fault stands for the process dying: the operation returns a CrashError
// and the store refuses everything afterwards, so the test closes it and
// opens the directory again to see what recovery makes of the disk.
type Faults struct {
	// At is called at each persistence point; a non-nil return crashes there.
	At func(point string) error
	// Torn is called before a journal frame of n bytes is written; a return
	// value in [0, n) writes only that many bytes and crashes.
	Torn func(n int) int
}

func (f *Faults) at(point string) error {
	if f == nil || f.At == nil {
		return nil
	}
	if err := f.At(point); err != nil {
		return &CrashError{Point: point}
	}
	return nil
}

func (f *Faults) torn(n int) int {
	if f == nil || f.Torn == nil {
		return -1
	}
	if k := f.Torn(n); k >= 0 && k < n {
		return k
	}
	return -1
}
