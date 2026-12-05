package procobs

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"golang.org/x/sys/unix"
)

// Handle refers to one process for as long as it is open: on Linux through
// a pidfd bound to the process's start time, so it never refers to another
// process that took the pid. Without a pidfd it checks the start time and
// the thread states on every look, which has the same meaning.
type Handle struct {
	pid   int
	start string
	fd    int // the pidfd, or -1 for the fallback
}

// noPidfd makes Open use the fallback, for tests of it.
var noPidfd bool

// Open opens the process pid whose start identity is start (as Identity
// returned it), or whichever process holds pid when start is empty. It
// returns ErrGone when there is no such process: none holds pid, or another
// one does.
func Open(pid int, start string) (*Handle, error) {
	fd := -1
	if !noPidfd {
		f, err := unix.PidfdOpen(pid, 0)
		if errors.Is(err, unix.ESRCH) {
			return nil, ErrGone
		}
		if err == nil {
			fd = f
		}
		// Any other error (ENOSYS before Linux 5.3, EPERM from a seccomp
		// filter) leaves the fallback.
	}
	st, err := readStat(fmt.Sprintf("/proc/%d/stat", pid))
	if err == nil && start != "" && st.start != start {
		err = ErrGone
	}
	if err != nil {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
		return nil, err
	}
	// The pidfd was opened before the start time was read. If the process
	// it refers to had been reaped and the pid taken by another before the
	// read, the start time would be the other's, and differ.
	return &Handle{pid: pid, start: st.start, fd: fd}, nil
}

// Identity is the start identity of the process pid: its start time in
// clock ticks after boot (field 22 of /proc/<pid>/stat). With the pid and
// BootID it names the process for practical purposes.
func Identity(pid int) (string, error) {
	st, err := readStat(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", err
	}
	return st.start, nil
}

// BootID names the current boot of the machine.
func BootID() (string, error) {
	raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

// PID is the process's pid.
func (h *Handle) PID() int { return h.pid }

// Start is the process's start identity.
func (h *Handle) Start() string { return h.start }

// Exited reports whether the process's whole thread group has exited (or
// been reaped). A process whose main thread has ended while another thread
// runs, as during an exec from a thread other than the main one, has not.
func (h *Handle) Exited() bool {
	if h.fd >= 0 {
		for {
			fds := []unix.PollFd{{Fd: int32(h.fd), Events: unix.POLLIN}}
			n, err := unix.Poll(fds, 0)
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if err == nil {
				return n > 0 && fds[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) != 0
			}
			break
		}
	}
	return !h.statAlive()
}

// statAlive is the fallback's liveness: the pid still holds the process
// started at h.start, and its main thread or another of its threads is
// neither a zombie nor dead.
func (h *Handle) statAlive() bool {
	root := fmt.Sprintf("/proc/%d", h.pid)
	st, err := readStat(root + "/stat")
	if err != nil || st.start != h.start {
		return false
	}
	if live(st.state) {
		return true
	}
	if _, ok := liveTask(root); !ok {
		return false
	}
	// The task directory was read after the stat: the pid must still hold
	// the same process.
	st, err = readStat(root + "/stat")
	return err == nil && st.start == h.start
}

func live(state string) bool { return state != "Z" && state != "X" && state != "x" }

// liveTask is the /proc directory of a thread of the process at root that is
// neither a zombie nor dead.
func liveTask(root string) (string, bool) {
	tasks, err := os.ReadDir(root + "/task")
	if err != nil {
		return "", false
	}
	for _, task := range tasks {
		dir := root + "/task/" + task.Name()
		if st, err := readStat(dir + "/stat"); err == nil && live(st.state) {
			return dir, true
		}
	}
	return "", false
}

// root is the /proc directory to read the process's environment and
// executable through: its own, or, while its main thread is a zombie and
// another thread runs, that thread's, which shares the address space.
func (h *Handle) root() string {
	root := fmt.Sprintf("/proc/%d", h.pid)
	if st, err := readStat(root + "/stat"); err == nil && !live(st.state) {
		if dir, ok := liveTask(root); ok {
			return dir
		}
	}
	return root
}

func (h *Handle) environ() ([]byte, error) {
	f, err := os.Open(h.root() + "/environ")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readAll(f)
}

func (h *Handle) imageSum() (string, error) {
	return fsutil.SHA256FileCached(h.root() + "/exe")
}

// Signal sends sig to the process alone, through the pidfd where there is
// one. ErrGone says the process has exited.
func (h *Handle) Signal(sig syscall.Signal) error {
	var err error
	if h.fd >= 0 {
		err = unix.PidfdSendSignal(h.fd, sig, nil, 0)
	} else if h.Exited() {
		return ErrGone
	} else {
		err = syscall.Kill(h.pid, sig)
	}
	if errors.Is(err, syscall.ESRCH) {
		return ErrGone
	}
	return err
}

// Close releases the handle.
func (h *Handle) Close() error {
	if h.fd < 0 {
		return nil
	}
	err := unix.Close(h.fd)
	h.fd = -1
	return err
}

// GroupMembers lists the processes in process group pgid.
func GroupMembers(pgid int) ([]int, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	var members []int
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		if g, err := syscall.Getpgid(pid); err == nil && g == pgid {
			members = append(members, pid)
		}
	}
	return members, nil
}

// Member is one process of a tree: its pid and start identity.
type Member struct {
	PID   int
	Start string
}

// Descendants lists every process below root in the process tree (children,
// their children, and so on), whatever process group or session they have
// moved to. A process whose parent has exited is no longer below root: it
// has been reparented. Callers prove root is the process they mean, before
// and after the call.
func Descendants(root int) ([]Member, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	children := map[int][]Member{}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		st, err := readStat(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil || !live(st.state) {
			continue
		}
		children[st.ppid] = append(children[st.ppid], Member{PID: pid, Start: st.start})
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

type stat struct {
	state, start string
	ppid         int
}

// readStatFile reads a /proc stat file, a variable so a test can make the
// read fail as it does for a process being reaped.
var readStatFile = os.ReadFile

// readStat reads the state and start time of a /proc stat file. A process
// that is gone, or being reaped (the read fails with ESRCH), is ErrGone.
func readStat(path string) (stat, error) {
	raw, err := readStatFile(path)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
		return stat{}, ErrGone
	}
	if err != nil {
		return stat{}, err
	}
	end := strings.LastIndexByte(string(raw), ')')
	if end < 0 {
		return stat{}, fmt.Errorf("%s: no command name", path)
	}
	_, suffix, _ := strings.Cut(string(raw)[end:], ") ")
	fields := strings.Fields(suffix)
	// The state first, the parent pid next, the start time (field 22) at
	// index 19.
	if len(fields) < 20 {
		return stat{}, fmt.Errorf("%s: %d fields", path, len(fields))
	}
	ppid, _ := strconv.Atoi(fields[1])
	return stat{state: fields[0], start: fields[19], ppid: ppid}, nil
}
