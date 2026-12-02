// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"time"
)

type execRequest struct {
	Command        []string `json:"command"`
	TimeoutSeconds int      `json:"timeoutSeconds,omitempty"`
}

type execResponse struct {
	Output   string `json:"output"`
	ExitCode int    `json:"exitCode"`
}

type logsResponse struct {
	Lines []string `json:"lines"`
}

func (a *Agent) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /agent/logs/{name}", a.handleLogs)
	mux.HandleFunc("POST /agent/exec/{name}", a.handleExec)
	return mux
}

func (a *Agent) handleLogs(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	a.mu.Lock()
	run := a.runs[name]
	a.mu.Unlock()
	if run == nil {
		http.Error(w, fmt.Sprintf("workload %s is not running on this node", name), http.StatusNotFound)
		return
	}
	tail := 100
	if v := r.URL.Query().Get("tail"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			tail = n
		}
	}
	writeJSON(w, http.StatusOK, logsResponse{Lines: run.runtime.Logs(tail)})
}

func (a *Agent) handleExec(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req execRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad exec request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(req.Command) == 0 {
		http.Error(w, "command is required", http.StatusBadRequest)
		return
	}
	a.mu.Lock()
	run := a.runs[name]
	a.mu.Unlock()
	if run == nil {
		http.Error(w, fmt.Sprintf("workload %s is not running on this node", name), http.StatusNotFound)
		return
	}
	timeout := 30 * time.Second
	if req.TimeoutSeconds > 0 {
		timeout = time.Duration(req.TimeoutSeconds) * time.Second
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	dir := workloadDir(a.cfg.Root, name)
	cmd := exec.CommandContext(ctx, req.Command[0], req.Command[1:]...)
	cmd.Dir = dir
	cmd.Env = workloadEnv(run.wl)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			code = 127
			out.WriteString(err.Error())
		}
	}
	writeJSON(w, http.StatusOK, execResponse{Output: out.String(), ExitCode: code})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
