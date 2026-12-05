package procobs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"golang.org/x/sys/unix"
)

// Handle refers to one process: on Darwin by its pid and start time, both
// read in one sysctl (kern.proc.pid) on every look. Darwin has no zombie
// main thread during an exec, so the process state of that one snapshot
// says whether it has exited.
type Handle struct {
	pid   int
	start string
}

// szomb is the zombie process state (SZOMB in sys/proc.h).
const szomb = 5

func kinfo(pid int) (*unix.KinfoProc, error) {
	k, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	// A pid that no process holds returns no record, which x/sys reports
	// as EIO.
	if errors.Is(err, unix.EIO) || errors.Is(err, unix.ESRCH) || errors.Is(err, unix.ENOENT) {
		return nil, ErrGone
	}
	if err != nil {
		return nil, err
	}
	if int(k.Proc.P_pid) != pid {
		return nil, ErrGone
	}
	return k, nil
}

func startOf(k *unix.KinfoProc) string {
	tv := k.Proc.P_starttime
	return fmt.Sprintf("%d.%06d", tv.Sec, tv.Usec)
}

// matches reports whether k is the process started at start. Records made
// before this package read the start time with `ps -o lstart`, in local
// time to the second, with its words joined by single spaces.
func matches(k *unix.KinfoProc, start string) bool {
	if start == startOf(k) {
		return true
	}
	return start == time.Unix(k.Proc.P_starttime.Sec, 0).Format("Mon Jan 2 15:04:05 2006")
}

// Open opens the process pid whose start identity is start (as Identity
// returned it), or whichever process holds pid when start is empty. It
// returns ErrGone when there is no such process.
func Open(pid int, start string) (*Handle, error) {
	k, err := kinfo(pid)
	if err != nil {
		return nil, err
	}
	if start == "" {
		start = startOf(k)
	} else if !matches(k, start) {
		return nil, ErrGone
	}
	return &Handle{pid: pid, start: start}, nil
}

// Identity is the start identity of the process pid: its start time to the
// microsecond.
func Identity(pid int) (string, error) {
	k, err := kinfo(pid)
	if err != nil {
		return "", err
	}
	return startOf(k), nil
}

// BootID names the current boot of the machine: kern.bootsessionuuid, which
// is fixed for the life of a boot. kern.boottime is derived from the
// calendar clock and moves when the clock is set, so it is only the
// fallback, at second precision, for a system without the uuid.
func BootID() (string, error) {
	if id, err := unix.Sysctl("kern.bootsessionuuid"); err == nil && id != "" {
		return id, nil
	}
	tv, err := unix.SysctlTimeval("kern.boottime")
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("boottime.%d", tv.Sec), nil
}

// PID is the process's pid.
func (h *Handle) PID() int { return h.pid }

// Start is the process's start identity.
func (h *Handle) Start() string { return h.start }

// Exited reports whether the process has exited: no process holds its pid,
// another one does, or it is a zombie.
func (h *Handle) Exited() bool {
	k, err := kinfo(h.pid)
	return err != nil || !matches(k, h.start) || k.Proc.P_stat == szomb
}

// procArgs reads the process's executable path and environment in one
// sysctl (KERN_PROCARGS2): an int32 argc, the executable path, padding,
// argc arguments, then the environment, each NUL-terminated.
func (h *Handle) procArgs() (string, []byte, error) {
	raw, err := unix.SysctlRaw("kern.procargs2", h.pid)
	if errors.Is(err, unix.EINVAL) {
		// Returned for a process that is exiting and for one the caller may
		// not read; Observe tells the two apart by whether it has exited.
		return "", nil, fmt.Errorf("procargs of pid %d: %w", h.pid, os.ErrPermission)
	}
	if err != nil {
		return "", nil, err
	}
	if len(raw) < 4 {
		return "", nil, fmt.Errorf("procargs of pid %d: short", h.pid)
	}
	argc := int(binary.NativeEndian.Uint32(raw))
	rest := raw[4:]
	end := bytes.IndexByte(rest, 0)
	if end < 0 {
		return "", nil, fmt.Errorf("procargs of pid %d: no executable path", h.pid)
	}
	path := string(rest[:end])
	rest = rest[end:]
	for len(rest) > 0 && rest[0] == 0 {
		rest = rest[1:]
	}
	for ; argc > 0 && len(rest) > 0; argc-- {
		end := bytes.IndexByte(rest, 0)
		if end < 0 {
			return path, nil, nil
		}
		rest = rest[end+1:]
	}
	var env bytes.Buffer
	for len(rest) > 0 {
		end := bytes.IndexByte(rest, 0)
		if end <= 0 {
			break
		}
		env.Write(rest[:end+1])
		rest = rest[end+1:]
	}
	return path, env.Bytes(), nil
}

func (h *Handle) environ() ([]byte, error) {
	_, env, err := h.procArgs()
	return env, err
}

// imageSum hashes the file at the path the process was executed from.
// Darwin offers no handle on the image itself, so a file replaced at that
// path since the exec is hashed as it is now.
func (h *Handle) imageSum() (string, error) {
	path, _, err := h.procArgs()
	if err != nil {
		return "", err
	}
	return fsutil.SHA256FileCached(path)
}

// Signal sends sig to the process alone. ErrGone says it has exited.
func (h *Handle) Signal(sig syscall.Signal) error {
	if h.Exited() {
		return ErrGone
	}
	if err := syscall.Kill(h.pid, sig); errors.Is(err, syscall.ESRCH) {
		return ErrGone
	} else {
		return err
	}
}

// Close releases the handle.
func (h *Handle) Close() error { return nil }

// GroupMembers lists the processes in process group pgid.
func GroupMembers(pgid int) ([]int, error) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if err != nil {
		return nil, err
	}
	var members []int
	for _, p := range procs {
		members = append(members, int(p.Proc.P_pid))
	}
	return members, nil
}

// Member is one process of a tree: its pid and start identity.
type Member struct {
	PID   int
	Start string
}

// Descendants lists every process below root in the process tree, whatever
// process group or session they have moved to. A process whose parent has
// exited has been reparented and is no longer below root.
func Descendants(root int) ([]Member, error) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		return nil, err
	}
	children := map[int][]Member{}
	for i := range procs {
		k := &procs[i]
		if k.Proc.P_stat == szomb {
			continue
		}
		ppid := int(k.Eproc.Ppid)
		children[ppid] = append(children[ppid], Member{PID: int(k.Proc.P_pid), Start: startOf(k)})
	}
	var out []Member
	visited := map[int]bool{root: true}
	queue := []int{root}
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		for _, m := range children[pid] {
			if visited[m.PID] {
				continue
			}
			visited[m.PID] = true
			out = append(out, m)
			queue = append(queue, m.PID)
		}
	}
	return out, nil
}
