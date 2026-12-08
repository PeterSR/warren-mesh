// Package sshlink implements a link over system OpenSSH.
package sshlink

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/warren-mesh/warren-mesh/sdk/go/link/bootstrap"
)

type Config struct {
	Port         int    `json:"port"`
	WarrenPort   int    `json:"-"` // the Link's shared section, not its config
	KnownHosts   string `json:"knownHosts"`
	IdentityFile string `json:"identityFile"`
}

var targetPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*@([a-zA-Z0-9][a-zA-Z0-9.-]*|\[[0-9a-fA-F:]+\])$`)

func checkTarget(target string) error {
	if len(target) > 253 || !targetPattern.MatchString(target) || strings.Contains(target, "..") {
		return &bootstrap.TargetError{Reason: "the SSH link needs the target as user@host, for example alice@server"}
	}
	return nil
}

func (c Config) Validate() error {
	if c.Port < 0 || c.Port > 65535 || c.WarrenPort < 0 || c.WarrenPort > 65535 {
		return errors.New("invalid SSH or Warren port")
	}
	for _, p := range []string{c.KnownHosts, c.IdentityFile} {
		if p != "" && (!filepath.IsAbs(p) || strings.ContainsAny(p, "\r\n\x00%") || strings.Contains(p, "\"")) {
			return errors.New("SSH credential paths must be literal absolute paths")
		}
	}
	return nil
}

func (c Config) opts() []string {
	opts := []string{"-F", "none", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
		"-o", "UpdateHostKeys=no", "-o", "ForwardAgent=no", "-o", "ForwardX11=no",
		"-o", "PermitLocalCommand=no", "-o", "ClearAllForwardings=yes", "-o", "EscapeChar=none",
		"-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=30", "-o", "ServerAliveCountMax=2"}
	if c.KnownHosts != "" {
		opts = append(opts, "-o", "UserKnownHostsFile=\""+filepath.ToSlash(c.KnownHosts)+"\"", "-o", "GlobalKnownHostsFile=none")
	}
	if c.IdentityFile != "" {
		opts = append(opts, "-o", "IdentitiesOnly=yes", "-i", c.IdentityFile)
	}
	if c.Port != 0 {
		opts = append(opts, "-o", "Port="+strconv.Itoa(c.Port))
	}
	return opts
}

func (c Config) ssh(ctx context.Context, target, command string) *exec.Cmd {
	return exec.CommandContext(ctx, "ssh", append(c.opts(), "-T", "--", sshTarget(target), command)...)
}
func sshTarget(target string) string {
	// ssh expects a bare IPv6 host while scp requires brackets.
	return strings.NewReplacer("[", "", "]", "").Replace(target)
}

func (c Config) Probe(ctx context.Context, target string) (string, error) {
	if err := checkTarget(target); err != nil {
		return "", err
	}
	raw, err := probeOutput(c.ssh(ctx, target, "uname -sm"))
	if err == nil {
		fields := strings.Fields(raw)
		if len(fields) == 2 {
			kernel, arch := strings.ToLower(fields[0]), strings.ToLower(fields[1])
			switch {
			case kernel == "linux" || kernel == "darwin":
				if a := archName(arch); a != "" {
					return kernel + "/" + a, nil
				}
			}
		}
	}
	raw, err = probeOutput(c.ssh(ctx, target, powershell(`$arch=$env:PROCESSOR_ARCHITEW6432; if (!$arch) { $arch=$env:PROCESSOR_ARCHITECTURE }; [Console]::WriteLine($arch)`)))
	if err == nil {
		if a := archName(strings.ToLower(strings.TrimSpace(raw))); a != "" {
			return "windows/" + a, nil
		}
	}
	return "", errors.New("SSH target platform unavailable")
}

func probeOutput(cmd *exec.Cmd) (string, error) {
	out, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	data, err := io.ReadAll(io.LimitReader(out, 257))
	if len(data) > 256 || err != nil {
		_ = cmd.Process.Kill()
	}
	wait := cmd.Wait()
	if len(data) > 256 || err != nil {
		return "", errors.New("invalid SSH probe output")
	}
	return string(data), wait
}

func archName(s string) string {
	switch s {
	case "x86_64", "amd64", "x64":
		return "amd64"
	case "arm64", "aarch64":
		return "arm64"
	}
	return ""
}

func (c Config) Run(ctx context.Context, req bootstrap.Run, dir string, stdin io.Reader, output io.Writer) error {
	p, err := c.Probe(ctx, req.Target)
	if err != nil {
		return err
	}
	stage := filepath.Base(dir)
	// The generated stage name is unique and belongs only to this request.
	targetWindows := strings.HasPrefix(p, "windows/")
	setup := "umask 077; mkdir -- " + quote(stage)
	cleanup := "rm -rf -- " + quote(stage)
	if targetWindows {
		setup = powershell(`$ErrorActionPreference='Stop'; New-Item -ItemType Directory -Path ` + psQuote(stage) + ` | Out-Null`)
		cleanup = powershell(`Remove-Item -LiteralPath ` + psQuote(stage) + ` -Recurse -Force -ErrorAction SilentlyContinue`)
	}
	if err := c.ssh(ctx, req.Target, setup).Run(); err != nil {
		return fmt.Errorf("SSH stage: %w", err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
		defer cancel()
		_ = c.ssh(cleanupCtx, req.Target, cleanup).Run()
	}()
	// scp uses SFTP. Filenames are fixed relative to a private stage.
	args := append(c.opts(), "-p", "--")
	for _, file := range req.Files {
		if file.Path != req.StdinFile {
			args = append(args, "./"+file.Path)
		}
	}
	args = append(args, req.Target+":"+stage+"/")
	upload := exec.CommandContext(ctx, "scp", args...)
	upload.Dir = dir
	if err := upload.Run(); err != nil {
		return fmt.Errorf("SCP upload: %w", err)
	}

	argv := slices.Clone(req.Command)
	var script string
	if targetWindows {
		args := windowsArgs(argv[1:])
		script = powershell(`$ErrorActionPreference='Stop'; $stage=` + psQuote(stage) +
			`; $rc=1; Push-Location -LiteralPath $stage; try { $start=New-Object Diagnostics.ProcessStartInfo; ` +
			`$start.FileName=Join-Path $PWD.Path ` + psQuote(argv[0]) + `; $start.WorkingDirectory=$PWD.Path; ` +
			`$start.UseShellExecute=$false; $start.Arguments=` + psQuote(args) +
			`; $proc=[Diagnostics.Process]::Start($start); $proc.WaitForExit(); $rc=$proc.ExitCode ` +
			`} finally { Pop-Location; Remove-Item -LiteralPath $stage -Recurse -Force -ErrorAction SilentlyContinue }; exit $rc`)
	} else {
		argv[0] = "./" + argv[0]
		for i := range argv {
			argv[i] = quote(argv[i])
		}
		// The subshell keeps the cleanup path relative to the login directory.
		script = "trap " + quote(cleanup) + " 0; (cd " + quote(stage) + " && " + strings.Join(argv, " ") + ")"
	}
	cmd := c.ssh(ctx, req.Target, script)
	// Uploads selected as standard input never enter the remote stage.
	cmd.Stdin = stdin
	cmd.WaitDelay = 2 * time.Second
	cmd.Stdout, cmd.Stderr = output, output
	return cmd.Run()
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'" }

// psQuote single-quotes s for PowerShell, which ends a quoted string at any
// of U+0027 and U+2018 to U+201B; each is doubled to stay literal.
func psQuote(s string) string {
	var b strings.Builder
	b.WriteByte('\'')
	for _, r := range s {
		b.WriteRune(r)
		if r == '\'' || (r >= '\u2018' && r <= '\u201b') {
			b.WriteRune(r)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// windowsArgs quotes a command line for a Windows executable using the
// Microsoft C/C++ argv convention. PowerShell receives it as a literal
// string and does not have to re-quote native arguments.
func windowsArgs(args []string) string {
	var out strings.Builder
	for i, arg := range args {
		if i > 0 {
			out.WriteByte(' ')
		}
		out.WriteByte('"')
		slashes := 0
		for _, c := range arg {
			if c == '\\' {
				slashes++
				continue
			}
			if c == '"' {
				slashes = 2*slashes + 1
			}
			out.WriteString(strings.Repeat("\\", slashes))
			slashes = 0
			out.WriteRune(c)
		}
		out.WriteString(strings.Repeat("\\", 2*slashes))
		out.WriteByte('"')
	}
	return out.String()
}

func powershell(script string) string {
	var encoded []byte
	for _, v := range utf16.Encode([]rune(script)) {
		encoded = binary.LittleEndian.AppendUint16(encoded, v)
	}
	return "powershell.exe -NoProfile -NonInteractive -EncodedCommand " + base64.StdEncoding.EncodeToString(encoded)
}

func (c Config) Dial(ctx context.Context, target string) (net.Conn, error) {
	if err := checkTarget(target); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	port := c.WarrenPort
	if port == 0 {
		port = 7780
	}
	// The CONNECT context is cancelled on success. The returned connection
	// owns the process and closes it independently of that context.
	cmd := exec.Command("ssh", append(c.opts(), "-vv", "-T", "-W", "127.0.0.1:"+strconv.Itoa(port), "--", sshTarget(target))...)
	read, childOut, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	childIn, write, err := os.Pipe()
	if err != nil {
		read.Close()
		childOut.Close()
		return nil, err
	}
	defer childOut.Close()
	defer childIn.Close()
	cmd.Stdin, cmd.Stdout = childIn, childOut
	stderr, childErr, err := os.Pipe()
	if err != nil {
		read.Close()
		write.Close()
		return nil, err
	}
	defer childErr.Close()
	cmd.Stderr = childErr
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	if err := cmd.Start(); err != nil {
		read.Close()
		write.Close()
		stderr.Close()
		return nil, err
	}
	_ = childErr.Close()
	p := &pipe{read: read, write: write, process: cmd.Process, remote: address(target), done: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(p.done) }()
	ready := make(chan bool, 1)
	go func() {
		defer stderr.Close()
		lines := bufio.NewScanner(stderr)
		for lines.Scan() {
			// OpenSSH's stdio forward is its only channel. Its confirmation
			// means host verification and the remote TCP connect both passed.
			if strings.HasPrefix(lines.Text(), "debug2: channel 0: open confirm ") {
				ready <- true
				_, _ = io.Copy(io.Discard, stderr)
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if ok && ctx.Err() == nil {
			return p, nil
		}
	case <-ctx.Done():
	}
	_ = p.Close()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, errors.New("SSH forwarding channel did not open")
}

type address string

func (a address) Network() string { return "ssh" }
func (a address) String() string  { return string(a) }

type pipe struct {
	read, write *os.File
	process     *os.Process
	remote      address
	once        sync.Once
	done        chan struct{}
}

func (p *pipe) Read(b []byte) (int, error)  { return p.read.Read(b) }
func (p *pipe) Write(b []byte) (int, error) { return p.write.Write(b) }
func (p *pipe) CloseWrite() error           { return p.write.Close() }
func (p *pipe) Close() error {
	p.once.Do(func() { _ = p.read.Close(); _ = p.write.Close(); _ = p.process.Kill(); <-p.done })
	return nil
}
func (p *pipe) LocalAddr() net.Addr  { return address("local") }
func (p *pipe) RemoteAddr() net.Addr { return p.remote }
func (p *pipe) SetDeadline(t time.Time) error {
	return errors.Join(p.SetReadDeadline(t), p.SetWriteDeadline(t))
}
func (p *pipe) SetReadDeadline(t time.Time) error  { return p.read.SetReadDeadline(t) }
func (p *pipe) SetWriteDeadline(t time.Time) error { return p.write.SetWriteDeadline(t) }
