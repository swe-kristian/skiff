// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"github.com/tetratelabs/wazero/sys"

	"github.com/swe-kristian/skiff/internal/api"
)

// LogBuffer is a fixed-size ring of output lines per workload.
type LogBuffer struct {
	mu    sync.Mutex
	lines []string
	cap   int
	part  []byte
}

func NewLogBuffer(capacity int) *LogBuffer {
	return &LogBuffer{cap: capacity}
}

func (l *LogBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.part = append(l.part, p...)
	for {
		i := bytes.IndexByte(l.part, '\n')
		if i < 0 {
			break
		}
		l.lines = append(l.lines, string(l.part[:i]))
		l.part = l.part[i+1:]
	}
	if len(l.lines) > l.cap {
		l.lines = l.lines[len(l.lines)-l.cap:]
	}
	return len(p), nil
}

func (l *LogBuffer) Tail(n int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n <= 0 || n > len(l.lines) {
		n = len(l.lines)
	}
	out := make([]string, n)
	copy(out, l.lines[len(l.lines)-n:])
	return out
}

// Runtime is one execution of a workload: a local process or a WASM module.
type Runtime interface {
	Start() error
	Stop(grace time.Duration)
	Logs(tail int) []string
	Exited() <-chan struct{}
	ExitCode() int
}

type procRuntime struct {
	cmd      *exec.Cmd
	logs     *LogBuffer
	exited   chan struct{}
	exitCode int
	memMB    int64
	once     sync.Once
	mu       sync.Mutex
}

func workloadEnv(w *api.Workload) []string {
	env := os.Environ()
	env = append(env, "SKIFF_WORKLOAD="+w.Metadata.Name, "SKIFF_NODE="+w.Spec.NodeName)
	for k, v := range w.Spec.Env {
		env = append(env, k+"="+v)
	}
	return env
}

// newProcRuntime builds a local process. Memory limits are applied with
// cgroup v2 when the filesystem allows it, otherwise with setrlimit through
// a re-exec of this binary, which is the only way to lower limits for a
// child process in Go.
func newProcRuntime(w *api.Workload, dir string) (*procRuntime, error) {
	argv := append([]string{}, w.Spec.Command...)
	argv = append(argv, w.Spec.Args...)
	if len(argv) == 0 {
		return nil, errors.New("process workload has no command")
	}
	logs := NewLogBuffer(2000)
	memMB := w.Spec.Resources.MemoryMB
	var cmd *exec.Cmd
	if memMB > 0 {
		self, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("locate agent binary: %w", err)
		}
		args := []string{"__limit", strconv.FormatInt(memMB, 10), "--"}
		args = append(args, argv...)
		cmd = exec.Command(self, args...)
	} else {
		cmd = exec.Command(argv[0], argv[1:]...)
	}
	cmd.Dir = dir
	cmd.Env = workloadEnv(w)
	cmd.Stdout = logs
	cmd.Stderr = logs
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return &procRuntime{cmd: cmd, logs: logs, exited: make(chan struct{}), memMB: memMB}, nil
}

func (r *procRuntime) Start() error {
	if err := r.cmd.Start(); err != nil {
		close(r.exited)
		return fmt.Errorf("start process: %w", err)
	}
	if r.cmd.Process != nil {
		_ = applyCgroupLimit(r.cmd.Process.Pid, r.cmd.Dir, r.memMB)
	}
	go func() {
		err := r.cmd.Wait()
		r.mu.Lock()
		switch {
		case err == nil:
			r.exitCode = 0
		default:
			var ee *exec.ExitError
			if errors.As(err, &ee) {
				r.exitCode = ee.ExitCode()
			} else {
				r.exitCode = 1
			}
		}
		r.mu.Unlock()
		r.once.Do(func() { close(r.exited) })
	}()
	return nil
}

func (r *procRuntime) Stop(grace time.Duration) {
	if r.cmd.Process == nil {
		return
	}
	pgid := -r.cmd.Process.Pid
	_ = syscall.Kill(pgid, syscall.SIGTERM)
	select {
	case <-r.exited:
	case <-time.After(grace):
		_ = syscall.Kill(pgid, syscall.SIGKILL)
		<-r.exited
	}
}

func (r *procRuntime) Logs(tail int) []string  { return r.logs.Tail(tail) }
func (r *procRuntime) Exited() <-chan struct{} { return r.exited }

func (r *procRuntime) ExitCode() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.exitCode
}

// applyCgroupLimit attempts a cgroup v2 memory cap for the workload
// process. It is best effort: most unprivileged environments cannot write
// to /sys/fs/cgroup, and the rlimit path already covers them.
func applyCgroupLimit(pid int, name string, memMB int64) error {
	if memMB <= 0 {
		return errors.New("no memory request")
	}
	base := "/sys/fs/cgroup/skiff"
	dir := filepath.Join(base, fmt.Sprintf("wl-%d", pid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "memory.max"), []byte(strconv.FormatInt(memMB*1024*1024, 10)), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(strconv.Itoa(pid)), 0o600)
}

type wasmRuntime struct {
	wl       *api.Workload
	logs     *LogBuffer
	exited   chan struct{}
	exitCode int
	cancel   context.CancelFunc
	runCtx   context.Context
	mu       sync.Mutex
}

func newWasmRuntime(w *api.Workload) *wasmRuntime {
	ctx, cancel := context.WithCancel(context.Background())
	return &wasmRuntime{wl: w, logs: NewLogBuffer(2000), exited: make(chan struct{}), cancel: cancel, runCtx: ctx}
}

// Start runs the module's _start export under WASI preview1. Stdout and
// stderr are captured into the log buffer and the socket interface is not
// instantiated, so modules cannot open network connections.
func (r *wasmRuntime) Start() error {
	bin, err := os.ReadFile(r.wl.Spec.WasmModule)
	if err != nil {
		close(r.exited)
		return fmt.Errorf("read wasm module: %w", err)
	}
	go func() {
		defer close(r.exited)
		defer r.cancel()
		ctx := r.runCtx
		rt := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfig().WithCloseOnContextDone(true))
		defer rt.Close(ctx)
		wasi_snapshot_preview1.MustInstantiate(ctx, rt)
		args := append([]string{}, r.wl.Spec.Command...)
		args = append(args, r.wl.Spec.Args...)
		mod, err := rt.InstantiateWithConfig(ctx, bin,
			wazero.NewModuleConfig().
				WithName(r.wl.Metadata.Name).
				WithArgs(args...).
				WithStdout(r.logs).
				WithStderr(r.logs).
				WithStdin(bytes.NewReader(nil)))
		if err != nil {
			fmt.Fprintf(r.logs, "skiff-agent: instantiate wasm: %v\n", err)
			r.setExit(1)
			return
		}
		entry := mod.ExportedFunction("_start")
		if entry == nil {
			fmt.Fprintf(r.logs, "skiff-agent: module has no _start export\n")
			r.setExit(1)
			return
		}
		if _, err := entry.Call(ctx); err != nil {
			var ee *sys.ExitError
			if errors.As(err, &ee) {
				r.setExit(int(ee.ExitCode()))
				return
			}
			if ctx.Err() != nil {
				r.setExit(0)
				return
			}
			fmt.Fprintf(r.logs, "skiff-agent: wasm execution: %v\n", err)
			r.setExit(1)
			return
		}
		r.setExit(0)
	}()
	return nil
}

func (r *wasmRuntime) setExit(code int) {
	r.mu.Lock()
	r.exitCode = code
	r.mu.Unlock()
}

func (r *wasmRuntime) Stop(grace time.Duration) {
	r.cancel()
	select {
	case <-r.exited:
	case <-time.After(grace):
	}
}

func (r *wasmRuntime) Logs(tail int) []string  { return r.logs.Tail(tail) }
func (r *wasmRuntime) Exited() <-chan struct{} { return r.exited }

func (r *wasmRuntime) ExitCode() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.exitCode
}

// RunLimitShim implements the re-exec target that lowers RLIMIT_AS before
// exec'ing the workload command. It only returns on failure.
func RunLimitShim(memMB string, argv []string) error {
	if len(argv) == 0 {
		return errors.New("__limit: no command")
	}
	mb, err := strconv.ParseInt(memMB, 10, 64)
	if err != nil {
		return fmt.Errorf("__limit: bad memory value: %w", err)
	}
	var lim syscall.Rlimit
	lim.Cur = uint64(mb) * 1024 * 1024
	lim.Max = uint64(mb) * 1024 * 1024
	if err := syscall.Setrlimit(syscall.RLIMIT_AS, &lim); err != nil {
		return fmt.Errorf("__limit: setrlimit: %w", err)
	}
	binary, err := exec.LookPath(argv[0])
	if err != nil {
		return fmt.Errorf("__limit: find %s: %w", argv[0], err)
	}
	return syscall.Exec(binary, argv, os.Environ())
}

// probeResult runs a probe command in the workload directory.
func probeResult(dir string, env []string, command []string, timeout time.Duration) bool {
	if len(command) == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Dir = dir
	cmd.Env = env
	return cmd.Run() == nil
}

// ProbeRunner executes readiness and liveness probes for one run.
type ProbeRunner struct {
	wl       *api.Workload
	dir      string
	stop     context.CancelFunc
	OnReady  func(bool)
	OnDeadly func()
}

func StartProbes(w *api.Workload, dir string, onReady func(bool), onDeadly func()) *ProbeRunner {
	ctx, cancel := context.WithCancel(context.Background())
	p := &ProbeRunner{wl: w, dir: dir, stop: cancel, OnReady: onReady, OnDeadly: onDeadly}
	env := workloadEnv(w)
	if w.Spec.ReadinessProbe != nil && len(w.Spec.ReadinessProbe.Exec) > 0 {
		go p.loop(ctx, w.Spec.ReadinessProbe, env, false)
	}
	if w.Spec.LivenessProbe != nil && len(w.Spec.LivenessProbe.Exec) > 0 {
		go p.loop(ctx, w.Spec.LivenessProbe, env, true)
	}
	return p
}

func (p *ProbeRunner) Stop() { p.stop() }

func (p *ProbeRunner) loop(ctx context.Context, pr *api.Probe, env []string, liveness bool) {
	period := time.Duration(pr.PeriodSeconds) * time.Second
	if period <= 0 {
		period = 10 * time.Second
	}
	initial := time.Duration(pr.InitialDelay) * time.Second
	select {
	case <-ctx.Done():
		return
	case <-time.After(initial):
	}
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	last := true
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		ok := probeResult(p.dir, env, pr.Exec, period)
		if liveness {
			if !ok {
				p.OnDeadly()
			}
			continue
		}
		if ok != last {
			last = ok
			p.OnReady(ok)
		}
	}
}

func workloadDir(root, name string) string {
	return filepath.Join(root, strings.ReplaceAll(name, ":", "-"))
}
