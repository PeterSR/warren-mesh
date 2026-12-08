package supervisor

import (
	"bufio"
	"container/heap"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

func serveLogs(w http.ResponseWriter, r *http.Request, state string) {
	q := r.URL.Query()
	program, instance := q.Get("program"), q.Get("instance")
	if (program != "" && !grammar.Label(program)) || (instance != "" && !ValidInstance(instance)) || (instance != "" && program == "") {
		upgrade.WriteError(w, 400, "logs", "invalid program or instance")
		return
	}
	tail := 100
	if s := q.Get("tail"); s != "" {
		var err error
		tail, err = strconv.Atoi(s)
		if err != nil || tail < 0 || tail > 10000 {
			upgrade.WriteError(w, 400, "logs", "tail must be 0 through 10000")
			return
		}
	}
	var since time.Time
	if s := q.Get("since"); s != "" {
		var err error
		since, err = time.Parse(time.RFC3339Nano, s)
		if err != nil {
			upgrade.WriteError(w, 400, "logs", "since must be an RFC3339 timestamp")
			return
		}
	}
	follow := q.Get("follow") == "true" || q.Get("follow") == "1"
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	offsets := map[string]int64{}
	if err := readLogs(w, state, program, instance, since, tail, offsets); err != nil {
		return
	}
	if !follow {
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := readLogs(w, state, program, instance, since, -1, offsets); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

type logRecord struct {
	stamp time.Time
	text  string
}

type logTail []logRecord

func (l logTail) Len() int           { return len(l) }
func (l logTail) Less(i, j int) bool { return l[i].stamp.Before(l[j].stamp) }
func (l logTail) Swap(i, j int)      { l[i], l[j] = l[j], l[i] }
func (l *logTail) Push(value any)    { *l = append(*l, value.(logRecord)) }
func (l *logTail) Pop() any {
	last := len(*l) - 1
	value := (*l)[last]
	(*l)[last] = logRecord{}
	*l = (*l)[:last]
	return value
}

func (l *logTail) add(record logRecord, tail int) {
	if len(*l) < tail {
		heap.Push(l, record)
	} else if !record.stamp.Before((*l)[0].stamp) {
		(*l)[0] = record
		heap.Fix(l, 0)
	}
}

func readLogs(w io.Writer, state, program, instance string, since time.Time, tail int, offsets map[string]int64) error {
	root := filepath.Join(state, "logs")
	var paths []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && program != "" && d.Name() != program {
				return filepath.SkipDir
			}
			return nil
		}
		id := strings.TrimSuffix(d.Name(), ".log")
		if d.Type().IsRegular() && filepath.Ext(path) == ".log" && (instance == "" || id == instance) {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	sort.Strings(paths)
	var lines logTail
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		fi, err := f.Stat()
		if err != nil || fi.ModTime().Before(since) {
			f.Close()
			continue
		}
		start := offsets[path]
		if start > fi.Size() {
			start = 0
		}
		if tail >= 0 {
			start = max(start, fi.Size()-1<<20)
		}
		_, _ = f.Seek(start, io.SeekStart)
		in := bufio.NewReaderSize(io.LimitReader(f, fi.Size()-start), 16<<10)
		for {
			line, err := in.ReadSlice('\n')
			offsets[path] = start + int64(len(line))
			start = offsets[path]
			if len(line) > 0 && tail != 0 {
				stamp := fi.ModTime()
				value := string(line)
				if prefix, message, ok := strings.Cut(value, "	"); ok {
					if parsed, err := time.Parse(time.RFC3339Nano, prefix); err == nil {
						stamp, value = parsed, message
					}
				}
				if !stamp.Before(since) {
					text := fmt.Sprintf("%s %s/%s %s", stamp.UTC().Format(time.RFC3339Nano), filepath.Base(filepath.Dir(path)),
						strings.TrimSuffix(filepath.Base(path), ".log"), value)
					if tail < 0 {
						if _, err := io.WriteString(w, text); err != nil {
							f.Close()
							return err
						}
					} else {
						lines.add(logRecord{stamp, text}, tail)
					}
				}
			}
			if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
				break
			}
		}
		f.Close()
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].stamp.Before(lines[j].stamp) })
	for _, line := range lines {
		if _, err := io.WriteString(w, line.text); err != nil {
			return err
		}
	}
	return nil
}

// The retention of program logs, per program, in <state>/logs/<program>:
// the logs of at most logKeep instances that no longer run, and at most
// logKeepBytes of them (or the newest alone), the oldest deleted first.
// The log of a running instance is truncated when it grows past
// liveLogLimit.
const (
	logKeep      = 32
	logKeepBytes = 64 << 20
)

// liveLogLimit is a variable for tests.
var liveLogLimit int64 = 64 << 20

// truncatable is the log file RecordLogs writes to, when it is one.
type truncatable interface {
	Stat() (os.FileInfo, error)
	Truncate(int64) error
}

// RecordLogs timestamps stdout and stderr records as a plugin receives them.
// Oversize lines are split into bounded records. When w is a regular file
// (opened for appending) that grows past liveLogLimit, it is truncated and
// goes on with a line that says so.
func RecordLogs(w io.Writer, input io.Reader) error {
	reader := bufio.NewReaderSize(input, 16<<10)
	file, _ := w.(truncatable)
	size := int64(-1)
	if file != nil {
		if fi, err := file.Stat(); err == nil && fi.Mode().IsRegular() {
			size = fi.Size()
		}
	}
	for {
		line, err := reader.ReadSlice('\n')
		if len(line) > 0 {
			record := time.Now().UTC().AppendFormat(nil, time.RFC3339Nano)
			record = append(record, '\t')
			record = append(record, line...)
			if record[len(record)-1] != '\n' {
				record = append(record, '\n')
			}
			if size >= 0 && size+int64(len(record)) > liveLogLimit {
				size = -1
				if file.Truncate(0) == nil {
					note := time.Now().UTC().AppendFormat(nil, time.RFC3339Nano)
					note = fmt.Appendf(note, "\twarren: the log reached %d bytes and was truncated\n", liveLogLimit)
					if _, err := w.Write(note); err != nil {
						return err
					}
					size = int64(len(note))
				}
			}
			if _, err := w.Write(record); err != nil {
				return err
			}
			if size >= 0 {
				size += int64(len(record))
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
	}
}

// ServeLogs answers GET /v1/supervisor/logs from the logs this SDK records
// under state. A Warren run without an installed seed (an unmanaged
// supervisor) uses it to serve its remote log reads.
func ServeLogs(w http.ResponseWriter, r *http.Request, state string) { serveLogs(w, r, state) }

// pruneLogs deletes the oldest logs of a program's instances that no longer
// run, past logKeep of them or logKeepBytes in all. The newest is always
// kept, even alone over logKeepBytes: it is the crash log most wanted.
// Instances in live are never touched, nor any file that is not an
// instance's log.
func pruneLogs(state, program string, live map[string]*instance) error {
	dir := filepath.Join(state, "logs", program)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	type retired struct {
		n    uint64
		name string
		size int64
	}
	var old []retired
	for _, e := range entries {
		id, ok := strings.CutSuffix(e.Name(), ".log")
		if !ok || !e.Type().IsRegular() || live[id] != nil {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimPrefix(id, "i"), 10, 64)
		if err != nil || !strings.HasPrefix(id, "i") || "i"+strconv.FormatUint(n, 10) != id {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		old = append(old, retired{n, e.Name(), fi.Size()})
	}
	// Newest first: keep while within both bounds.
	sort.Slice(old, func(i, j int) bool { return old[i].n > old[j].n })
	var kept int
	var bytes int64
	var errs []error
	full := false
	for _, r := range old {
		full = full || kept == logKeep || (kept > 0 && bytes+r.size > logKeepBytes)
		if !full {
			kept++
			bytes += r.size
			continue
		}
		if err := os.Remove(filepath.Join(dir, r.name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
