package process

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unsafe"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"golang.org/x/sys/windows"
)

type execBackend struct {
	mu        sync.Mutex
	processes map[string]*jobProcess
}
type jobProcess struct {
	mu           sync.Mutex
	closed       bool
	job, process windows.Handle
	pid          int
	started      time.Time
}

// New is the backend for a mesh. Each launch runs in its own Job Object.
func New(supervisor.Seed) supervisor.Backend {
	return &execBackend{processes: map[string]*jobProcess{}}
}
func launchProcess([]string) error { return errors.New("launch-process is unavailable on Windows") }

func loggedRun([]string) error { return errors.New("logged-run is unavailable on Windows") }

// Start launches l as a new process and returns once it is recorded.
func (b *execBackend) Start(ctx context.Context, l supervisor.Launch) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := b.processes[l.Nonce]; ok {
		return errors.New("launch already exists")
	}
	if err := l.Binary.Verify(); err != nil {
		return err
	}
	starts.Add(1)
	if err := os.MkdirAll(filepath.Dir(l.Log), 0700); err != nil {
		return err
	}
	file, err := os.OpenFile(l.Log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	src, dst, err := os.Pipe()
	if err != nil {
		file.Close()
		return err
	}
	logStarted := false
	defer func() {
		_ = dst.Close()
		if !logStarted {
			_ = src.Close()
			_ = file.Close()
		}
	}()
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			windows.CloseHandle(job)
		}
	}()
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		return err
	}
	image, err := windows.UTF16PtrFromString(l.Binary.Path)
	if err != nil {
		return err
	}
	args, err := windows.UTF16PtrFromString(windows.ComposeCommandLine(append([]string{l.Binary.Path}, l.Args...)))
	if err != nil {
		return err
	}
	var dir *uint16
	if l.Dir != "" {
		dir, err = windows.UTF16PtrFromString(l.Dir)
		if err != nil {
			return err
		}
	}
	env := l.Environment()
	for _, name := range []string{"PATH", "USERPROFILE", "SystemRoot", "TEMP", "TMP", "GOTMPDIR"} {
		if _, ok := env[name]; !ok {
			if value, ok := os.LookupEnv(name); ok {
				env[name] = value
			}
		}
	}
	var entries []string
	for k, v := range env {
		entries = append(entries, k+"="+v)
	}
	sort.Slice(entries, func(i, j int) bool { return strings.ToUpper(entries[i]) < strings.ToUpper(entries[j]) })
	block := utf16.Encode([]rune(strings.Join(entries, "\x00") + "\x00\x00"))
	out := windows.Handle(dst.Fd())
	if err := windows.SetHandleInformation(out, windows.HANDLE_FLAG_INHERIT, windows.HANDLE_FLAG_INHERIT); err != nil {
		return err
	}
	var stdin windows.Handle
	nul, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	defer nul.Close()
	stdin = windows.Handle(nul.Fd())
	if err := windows.SetHandleInformation(stdin, windows.HANDLE_FLAG_INHERIT, windows.HANDLE_FLAG_INHERIT); err != nil {
		return err
	}
	attrs, err := windows.NewProcThreadAttributeList(2)
	if err != nil {
		return err
	}
	defer attrs.Delete()
	handles := [2]windows.Handle{stdin, out}
	if err := attrs.Update(windows.PROC_THREAD_ATTRIBUTE_HANDLE_LIST, unsafe.Pointer(&handles[0]), unsafe.Sizeof(handles)); err != nil {
		return err
	}
	// PROC_THREAD_ATTRIBUTE_JOB_LIST is the input attribute numbered 13
	// in the Windows SDK. Creation-time assignment closes the orphan gap.
	const jobList = 0x0002000d
	if err := attrs.Update(jobList, unsafe.Pointer(&job), unsafe.Sizeof(job)); err != nil {
		return err
	}
	si := windows.StartupInfoEx{StartupInfo: windows.StartupInfo{
		Flags: windows.STARTF_USESTDHANDLES, StdInput: stdin, StdOutput: out, StdErr: out,
	}, ProcThreadAttributeList: attrs.List()}
	si.StartupInfo.Cb = uint32(unsafe.Sizeof(si))
	var pi windows.ProcessInformation
	flags := uint32(windows.EXTENDED_STARTUPINFO_PRESENT | windows.CREATE_UNICODE_ENVIRONMENT | windows.CREATE_NEW_PROCESS_GROUP)
	if err := windows.CreateProcess(image, args, nil, nil, true, flags, &block[0], dir, &si.StartupInfo, &pi); err != nil {
		return err
	}
	defer windows.CloseHandle(pi.Thread)
	logStarted = true
	go func() {
		defer src.Close()
		defer file.Close()
		_ = supervisor.RecordLogs(file, src)
	}()
	b.processes[l.Nonce] = &jobProcess{job: job, process: pi.Process, pid: int(pi.ProcessId), started: time.Now()}
	ok = true
	return nil
}

func (b *execBackend) process(nonce string) *jobProcess {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.processes[nonce]
}

// Inspect finds the process of l, matching its full identity.
func (b *execBackend) Inspect(ctx context.Context, l supervisor.Launch) (supervisor.Process, error) {
	p := b.process(l.Nonce)
	if p == nil {
		return supervisor.Process{}, ctx.Err()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return supervisor.Process{}, nil
	}
	state, err := windows.WaitForSingleObject(p.process, 0)
	if err != nil {
		return supervisor.Process{}, err
	}
	if state == uint32(windows.WAIT_TIMEOUT) {
		return supervisor.Process{PID: p.pid, Since: p.started, Running: true}, nil
	}
	var exit uint32
	if err := windows.GetExitCodeProcess(p.process, &exit); err != nil {
		return supervisor.Process{}, err
	}
	code := int(exit)
	return supervisor.Process{Exit: &supervisor.Exit{Code: &code, At: time.Now()}}, nil
}

// Stop ends the process of l, after grace for it to exit on its own.
func (b *execBackend) Stop(ctx context.Context, l supervisor.Launch, grace time.Duration) error {
	p := b.process(l.Nonce)
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	state, err := windows.WaitForSingleObject(p.process, 0)
	if err != nil {
		return err
	}
	if state == uint32(windows.WAIT_TIMEOUT) && grace > 0 && windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, uint32(p.pid)) == nil {
		deadline := time.Now().Add(grace)
		for time.Now().Before(deadline) {
			state, err := windows.WaitForSingleObject(p.process, 50)
			if err != nil {
				return err
			}
			if state != uint32(windows.WAIT_TIMEOUT) || ctx.Err() != nil {
				break
			}
		}
	}
	// The leader may have exited while descendants remain in the job.
	if err := windows.TerminateJobObject(p.job, 1); err != nil {
		return err
	}
	state, err = windows.WaitForSingleObject(p.process, 5000)
	if err != nil {
		return err
	}
	if state == uint32(windows.WAIT_TIMEOUT) {
		return errors.New("job process did not stop")
	}
	p.closed = true
	b.mu.Lock()
	delete(b.processes, l.Nonce)
	b.mu.Unlock()
	return errors.Join(windows.CloseHandle(p.job), windows.CloseHandle(p.process))
}

func recordLogs() error { return supervisor.RecordLogs(os.Stdout, os.Stdin) }
