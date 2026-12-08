package store

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// Journal file layout (little endian):
//
//	header  magic[8] format u32 first u64 floorWall i64 floorCounter u16
//	        pad u16 seqBlock u64 crc32c u32   (44 bytes)
//	frame   num u64 type u16 length u32 hcrc u32 payload[length] pcrc u32
//
// first is the number of the first entry in the file. floor and seqBlock are
// the HLC floor and the seq block as of the entries before first (zero when
// none), so compaction loses nothing. hcrc covers num, type and length;
// pcrc covers the 14 header bytes and the payload. Entry numbers are
// consecutive.
const (
	journalMagic     = "WRNJRNL\x00"
	journalFormat    = 2
	journalHeaderLen = 44
	frameHeaderLen   = 18
	frameTrailerLen  = 4
	maxEntryLen      = 32 << 20
)

// Entry types. Warren writes only types the previous binary reads until a
// self-update is promoted; a new type needs a new journal format
// version.
const (
	// TypeMutation: payload is a JSON Mutation.
	TypeMutation uint16 = 1
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type jheader struct {
	Format    uint32
	First     uint64
	FloorWall int64
	FloorCtr  uint16
	SeqBlock  uint64
}

func (h jheader) encode() []byte {
	b := make([]byte, journalHeaderLen)
	copy(b, journalMagic)
	format := h.Format
	if format == 0 {
		format = journalFormat
	}
	binary.LittleEndian.PutUint32(b[8:], format)
	binary.LittleEndian.PutUint64(b[12:], h.First)
	binary.LittleEndian.PutUint64(b[20:], uint64(h.FloorWall))
	binary.LittleEndian.PutUint16(b[28:], h.FloorCtr)
	binary.LittleEndian.PutUint64(b[32:], h.SeqBlock)
	binary.LittleEndian.PutUint32(b[40:], crc32.Checksum(b[:40], castagnoli))
	return b
}

func decodeHeader(b []byte) (jheader, error) {
	var h jheader
	if len(b) < journalHeaderLen {
		return h, fmt.Errorf("%w: short header", ErrJournalCorrupt)
	}
	if string(b[:8]) != journalMagic {
		return h, fmt.Errorf("%w: bad magic", ErrJournalCorrupt)
	}
	if crc32.Checksum(b[:40], castagnoli) != binary.LittleEndian.Uint32(b[40:]) {
		return h, fmt.Errorf("%w: bad header checksum", ErrJournalCorrupt)
	}
	h.Format = binary.LittleEndian.Uint32(b[8:])
	if h.Format != 1 && h.Format != journalFormat {
		return h, fmt.Errorf("%w: %d", ErrJournalVersion, h.Format)
	}
	h.First = binary.LittleEndian.Uint64(b[12:])
	h.FloorWall = int64(binary.LittleEndian.Uint64(b[20:]))
	h.FloorCtr = binary.LittleEndian.Uint16(b[28:])
	h.SeqBlock = binary.LittleEndian.Uint64(b[32:])
	if h.First < 1 {
		return h, fmt.Errorf("%w: first entry 0", ErrJournalCorrupt)
	}
	return h, nil
}

func encodeFrame(num uint64, typ uint16, payload []byte) []byte {
	b := make([]byte, frameHeaderLen+len(payload)+frameTrailerLen)
	binary.LittleEndian.PutUint64(b[0:], num)
	binary.LittleEndian.PutUint16(b[8:], typ)
	binary.LittleEndian.PutUint32(b[10:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(b[14:], crc32.Checksum(b[:14], castagnoli))
	copy(b[frameHeaderLen:], payload)
	c := crc32.Update(crc32.Checksum(b[:14], castagnoli), castagnoli, payload)
	binary.LittleEndian.PutUint32(b[frameHeaderLen+len(payload):], c)
	return b
}

// jentry is one verified frame.
type jentry struct {
	Num     uint64
	Type    uint16
	Payload []byte
	Frame   []byte // the whole frame, for compaction
}

// scanResult is what a pass over the journal file found.
type scanResult struct {
	Header  jheader
	Entries []jentry
	// ValidEnd is the offset after the last verified frame.
	ValidEnd int64
	// Torn is true when the file ends in a physically incomplete frame.
	Torn bool
	Size int64
}

// LastNum is the number of the last verified entry (First-1 when none).
func (r *scanResult) LastNum() uint64 { return r.Header.First + uint64(len(r.Entries)) - 1 }

// scanJournal reads and verifies a journal file. A physically incomplete
// final frame, or a final frame zeroed from some offset to EOF, sets Torn; every other defect is ErrJournalCorrupt.
func scanJournal(data []byte) (*scanResult, error) {
	h, err := decodeHeader(data)
	if err != nil {
		return nil, err
	}
	r := &scanResult{Header: h, ValidEnd: journalHeaderLen, Size: int64(len(data))}
	pos := journalHeaderLen
	next := h.First
	// zstart is where the run of zeros that reaches EOF begins.
	zstart := len(data)
	for zstart > journalHeaderLen && data[zstart-1] == 0 {
		zstart--
	}
	// tornZeroed: a bad frame is a torn tail when everything from some
	// offset inside it to EOF is zero (a multi-page append of which only the
	// first pages reached the disk, the rest read back as zeros) and the
	// frame reaches EOF. Non-zero garbage stays corrupt.
	//
	// A checksum ends in a zero byte one time in 256, so a whole frame
	// damaged elsewhere can also end in zeros. When the zeros start inside
	// the trailer, the header and payload are on disk in full and sum is
	// the checksum they should carry: a torn write leaves the trailer bytes
	// before the zeros equal to it, damage elsewhere does not.
	tornZeroed := func(frameEnd int, sum uint32) bool {
		if !(zstart > pos && zstart < len(data) && zstart < frameEnd && frameEnd >= len(data)) {
			return false
		}
		tr := frameEnd - frameTrailerLen
		if zstart <= tr {
			return true
		}
		var want [frameTrailerLen]byte
		binary.LittleEndian.PutUint32(want[:], sum)
		return string(data[tr:zstart]) == string(want[:zstart-tr])
	}
	for pos < len(data) {
		// A filesystem can extend a file with zeros that never held a frame:
		// zeros to the end are a torn tail. Anything else that does not parse
		// stays corrupt.
		if allZero(data[pos:]) {
			r.Torn = true
			break
		}
		rem := len(data) - pos
		if rem < frameHeaderLen {
			r.Torn = true
			break
		}
		hd := data[pos : pos+frameHeaderLen]
		if crc32.Checksum(hd[:14], castagnoli) != binary.LittleEndian.Uint32(hd[14:]) {
			if zstart > pos && zstart < pos+frameHeaderLen {
				r.Torn = true // the header itself was zeroed from inside
				break
			}
			return nil, fmt.Errorf("%w: bad frame header at offset %d", ErrJournalCorrupt, pos)
		}
		num := binary.LittleEndian.Uint64(hd[0:])
		typ := binary.LittleEndian.Uint16(hd[8:])
		n := binary.LittleEndian.Uint32(hd[10:])
		if num != next {
			return nil, fmt.Errorf("%w: entry %d where %d was expected", ErrJournalCorrupt, num, next)
		}
		if typ != TypeMutation {
			return nil, fmt.Errorf("%w: unknown entry type %d (entry %d)", ErrJournalCorrupt, typ, num)
		}
		if n > maxEntryLen {
			return nil, fmt.Errorf("%w: entry %d of %d bytes", ErrJournalCorrupt, num, n)
		}
		total := frameHeaderLen + int(n) + frameTrailerLen
		if rem < total {
			r.Torn = true
			break
		}
		payload := data[pos+frameHeaderLen : pos+frameHeaderLen+int(n)]
		want := binary.LittleEndian.Uint32(data[pos+frameHeaderLen+int(n):])
		if sum := crc32.Update(crc32.Checksum(hd[:14], castagnoli), castagnoli, payload); sum != want {
			if tornZeroed(pos+total, sum) {
				r.Torn = true
				break
			}
			return nil, fmt.Errorf("%w: bad checksum on entry %d", ErrJournalCorrupt, num)
		}
		r.Entries = append(r.Entries, jentry{Num: num, Type: typ, Payload: payload, Frame: data[pos : pos+total]})
		pos += total
		r.ValidEnd = int64(pos)
		next++
	}
	return r, nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// journal is the open append-only file.
type journal struct {
	format uint32
	path   string
	f      *os.File
	next   uint64 // number of the next entry
	size   int64  // bytes of verified content
	faults *Faults
}

func journalPath(dir string) string { return filepath.Join(dir, "journal.log") }

// createJournal writes a fresh journal with header h, atomically.
func createJournal(path string, h jheader) error {
	return fsutil.WriteAtomic(path, h.encode(), 0o600)
}

// openJournal opens path for appending at validEnd, truncating a torn tail.
func openJournal(path string, scan *scanResult, faults *Faults) (*journal, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if scan.Size != scan.ValidEnd {
		if err := f.Truncate(scan.ValidEnd); err != nil {
			f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
	}
	if _, err := f.Seek(scan.ValidEnd, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return &journal{format: scan.Header.Format, path: path, f: f, next: scan.LastNum() + 1, size: scan.ValidEnd, faults: faults}, nil
}

// append writes one entry and fsyncs it. When it returns nil the entry is
// durable. A failed write is rolled back when possible; an injected crash
// leaves the disk exactly as the crash would.
func (j *journal) append(typ uint16, payload []byte) (uint64, error) {
	if len(payload) > maxEntryLen {
		return 0, fmt.Errorf("%w: entry of %d bytes", ErrBadMutation, len(payload))
	}
	if err := j.faults.at(PointJournalBeforeWrite); err != nil {
		return 0, err
	}
	num := j.next
	frame := encodeFrame(num, typ, payload)
	if k := j.faults.torn(len(frame)); k >= 0 {
		_, _ = j.f.Write(frame[:k])
		_ = j.f.Sync()
		return 0, &CrashError{Point: "journal.torn-write"}
	}
	if _, err := j.f.Write(frame); err != nil {
		j.rollback()
		return 0, fmt.Errorf("store: journal write: %w", err)
	}
	if err := j.faults.at(PointJournalAfterWrite); err != nil {
		return 0, err
	}
	if err := j.f.Sync(); err != nil {
		// Unknown whether the entry reached the disk: the store is broken.
		return 0, fmt.Errorf("%w: journal fsync: %v", ErrBroken, err)
	}
	j.next++
	j.size += int64(len(frame))
	if err := j.faults.at(PointJournalAfterSync); err != nil {
		return num, err
	}
	return num, nil
}

// rollback cuts the file back to the last verified size after a failed write.
func (j *journal) rollback() {
	if j.f.Truncate(j.size) == nil {
		_, _ = j.f.Seek(j.size, io.SeekStart)
	}
}

func (j *journal) close() error {
	if j.f == nil {
		return nil
	}
	err := j.f.Close()
	j.f = nil
	return err
}

// compact rewrites the journal without the entries at or below keepAfter, as
// temp file, fsync, rename, parent directory fsync. The new header folds the
// HLC floor and seq block of the dropped entries (and of the old header) so
// nothing they decided is lost. The caller holds the store lock, so no append
// runs meanwhile.
func (j *journal) compact(keepAfter uint64) error { return j.compactTo(keepAfter, 0) }

// compactTo is compact with an optional format change. Compaction alone keeps
// the header format (format 0), so a journal never becomes unreadable to the
// previous binary while a self-update is on probation; only an explicit
// upgrade names a new format.
func (j *journal) compactTo(keepAfter uint64, format uint32) error {
	data, err := os.ReadFile(j.path)
	if err != nil {
		return err
	}
	scan, err := scanJournal(data)
	if err != nil {
		return err
	}
	if keepAfter < scan.Header.First-1 {
		keepAfter = scan.Header.First - 1
	}
	if last := scan.LastNum(); keepAfter > last {
		keepAfter = last
	}
	if format == 0 {
		format = scan.Header.Format
	}
	if keepAfter == scan.Header.First-1 && scan.Header.Format == format {
		return nil // nothing to drop
	}
	h := scan.Header
	h.Format = format
	var keep []jentry
	for _, e := range scan.Entries {
		if e.Num <= keepAfter {
			var m Mutation
			if err := unmarshalMutation(e.Payload, &m); err != nil {
				return fmt.Errorf("store: compact: entry %d: %w", e.Num, err)
			}
			if m.HLCFloor != nil {
				h.FloorWall, h.FloorCtr = m.HLCFloor.Wall, m.HLCFloor.Counter
			}
			if m.SeqBlock > h.SeqBlock {
				h.SeqBlock = m.SeqBlock
			}
			continue
		}
		keep = append(keep, e)
	}
	h.First = keepAfter + 1
	tmp := j.path + ".compact"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	cleanup := func(err error) error { f.Close(); os.Remove(tmp); return err }
	if _, err := f.Write(h.encode()); err != nil {
		return cleanup(err)
	}
	for _, e := range keep {
		if _, err := f.Write(e.Frame); err != nil {
			return cleanup(err)
		}
	}
	if err := f.Sync(); err != nil {
		return cleanup(err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := j.faults.at(PointCompactBeforeRename); err != nil {
		return err
	}
	// Close the old file first: Windows cannot rename over an open file.
	if err := j.close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, j.path); err != nil {
		return err
	}
	if err := j.faults.at(PointCompactAfterRename); err != nil {
		return err
	}
	if err := fsutil.SyncDir(filepath.Dir(j.path)); err != nil {
		return err
	}
	data, err = os.ReadFile(j.path)
	if err != nil {
		return err
	}
	scan, err = scanJournal(data)
	if err != nil {
		return err
	}
	nj, err := openJournal(j.path, scan, j.faults)
	if err != nil {
		return err
	}
	*j = *nj
	return nil
}
