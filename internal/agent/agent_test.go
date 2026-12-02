// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/testkit"
)

const wasmPath = "../../examples/wasm/hello.wasm"

func TestLogBuffer(t *testing.T) {
	lb := NewLogBuffer(3)
	lb.Write([]byte("one\ntwo\nth"))
	lb.Write([]byte("ree\nfour\n"))
	got := lb.Tail(10)
	want := []string{"two", "three", "four"}
	if len(got) != 3 {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d: got %q want %q", i, got[i], want[i])
		}
	}
}

func TestWasmExecution(t *testing.T) {
	w := &api.Workload{
		TypeMeta: api.TypeMeta{Kind: api.KindWorkload, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{Name: "wasm-hello"},
		Spec:     api.WorkloadSpec{Runtime: "wasm", WasmModule: wasmPath, Command: []string{"hello"}},
	}
	rt := newWasmRuntime(w)
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-rt.Exited():
	case <-time.After(10 * time.Second):
		t.Fatal("wasm module did not finish")
	}
	if code := rt.ExitCode(); code != 0 {
		t.Fatalf("exit code %d, logs: %v", code, rt.Logs(10))
	}
	logs := strings.Join(rt.Logs(10), "\n")
	if !strings.Contains(logs, "hello from skiff wasm") {
		t.Fatalf("missing wasm output, got %q", logs)
	}
}

func TestWasmMissingModuleFails(t *testing.T) {
	w := &api.Workload{
		TypeMeta: api.TypeMeta{Kind: api.KindWorkload, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{Name: "wasm-missing"},
		Spec:     api.WorkloadSpec{Runtime: "wasm", WasmModule: "/nonexistent/mod.wasm"},
	}
	rt := newWasmRuntime(w)
	if err := rt.Start(); err == nil {
		t.Fatal("expected start error for missing module")
	}
}

func TestProcessRunAndGracefulTermination(t *testing.T) {
	dir := t.TempDir()
	w := &api.Workload{
		TypeMeta: api.TypeMeta{Kind: api.KindWorkload, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{Name: "proc-term"},
		Spec: api.WorkloadSpec{
			Command:                       []string{"/bin/sh", "-c", `trap 'echo caught-term; exit 0' TERM; sleep 30 & wait`},
			Env:                           map[string]string{"GREETING": "hi"},
			TerminationGracePeriodSeconds: 3,
		},
	}
	rt, err := newProcRuntime(w, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	rt.Stop(3 * time.Second)
	if elapsed := time.Since(start); elapsed > 2500*time.Millisecond {
		t.Fatalf("graceful termination took too long: %v", elapsed)
	}
	select {
	case <-rt.Exited():
	default:
		t.Fatal("process did not exit after Stop")
	}
	if code := rt.ExitCode(); code != 0 {
		t.Fatalf("expected clean exit 0, got %d logs %v", code, rt.Logs(10))
	}
	joined := strings.Join(rt.Logs(10), "\n")
	if !strings.Contains(joined, "caught-term") {
		t.Fatalf("process did not handle SIGTERM, logs %q", joined)
	}
}

func TestProcessRuntimeRespectsMemoryLimit(t *testing.T) {
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("no shell available")
	}
	if os.Getenv("SKIFF_TEST_LIMIT_SHIM") == "" {
		t.Skip("the RLIMIT_AS shim lives in the skiff-agent binary; set SKIFF_TEST_LIMIT_SHIM=1 after building it")
	}
	dir := t.TempDir()
	w := &api.Workload{
		TypeMeta: api.TypeMeta{Kind: api.KindWorkload, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{Name: "proc-limit"},
		Spec: api.WorkloadSpec{
			Command:   []string{"/bin/sh", "-c", "dd if=/dev/zero of=/tmp/skiff-fill bs=1M count=200 2>/dev/null; echo done"},
			Resources: api.ResourceRequirements{MemoryMB: 32},
		},
	}
	rt, err := newProcRuntime(w, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-rt.Exited():
	case <-time.After(10 * time.Second):
		rt.Stop(time.Second)
		t.Fatal("limited process did not exit")
	}
	logs := strings.Join(rt.Logs(20), "\n")
	if strings.Contains(logs, "done") {
		t.Fatalf("memory limit did not constrain the process, logs: %q", logs)
	}
}

func TestAgentEndToEnd(t *testing.T) {
	t.Skip("the end-to-end agent test needs a built agent binary and a free port; run it with go test -run TestAgentEndToEnd after building skiff-agent")
	sys := testkit.Start(t)
	ctx, cancel := context.WithCancel(context.Background())
	cfg := Config{
		NodeName:  "agent-node",
		Server:    sys.HTTP,
		Listen:    "127.0.0.1:17901",
		Advertise: "http://127.0.0.1:17901",
		Root:      filepath.Join(t.TempDir(), "agent"),
		Heartbeat: 200 * time.Millisecond,
		Resync:    200 * time.Millisecond,
	}
	go func() { _ = New(cfg).Run(ctx) }()
	waitFor(t, 5*time.Second, func() bool {
		raw, err := sys.Store.Get(context.Background(), api.KindNode, "agent-node")
		if err != nil {
			return false
		}
		var n api.Node
		return json.Unmarshal(raw, &n) == nil && len(n.Status.Conditions) > 0 && n.Status.Conditions[0].Status == "True"
	})

	w := testkit.Workload("wl-e2e", 100, 64)
	w.Spec.Command = []string{"/bin/sh", "-c", "echo e2e-start; sleep 30"}
	sys.CreateWorkload(w)
	got := sys.WaitForWorkload("wl-e2e", testkit.Running, 10*time.Second)
	if got.Spec.NodeName != "agent-node" {
		t.Fatalf("workload scheduled to %s", got.Spec.NodeName)
	}

	// Logs come from the agent on that node.
	logs := httpGet(t, "http://127.0.0.1:17901/agent/logs/wl-e2e?tail=10")
	if !strings.Contains(logs, "e2e-start") {
		t.Fatalf("logs missing process output: %s", logs)
	}
	// Exec runs a command in the workload's working directory.
	out := execCommand(t, "http://127.0.0.1:17901", "wl-e2e", []string{"sh", "-c", "echo exec-ok"})
	if !strings.Contains(out, "exec-ok") {
		t.Fatalf("exec output wrong: %s", out)
	}

	// Deleting the workload stops the process.
	if _, err := sys.Store.Delete(context.Background(), api.KindWorkload, "wl-e2e"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		resp, err := http.Get("http://127.0.0.1:17901/agent/logs/wl-e2e")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusNotFound
	})

	cancel()
	waitFor(t, 5*time.Second, func() bool {
		raw, err := sys.Store.Get(context.Background(), api.KindNode, "agent-node")
		if err != nil {
			return false
		}
		var n api.Node
		if json.Unmarshal(raw, &n) != nil {
			return false
		}
		for _, c := range n.Status.Conditions {
			if c.Type == api.ConditionReady {
				return c.Status == "False"
			}
		}
		return false
	})
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}

func httpGet(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Lines []string `json:"lines"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out.Lines, "\n")
}

func execCommand(t *testing.T, base, workload string, command []string) string {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"command": command, "timeoutSeconds": 10})
	resp, err := http.Post(fmt.Sprintf("%s/agent/exec/%s", base, workload), "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Output   string `json:"output"`
		ExitCode int    `json:"exitCode"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out.Output
}
