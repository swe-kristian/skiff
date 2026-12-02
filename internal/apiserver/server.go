// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package apiserver exposes the skiff REST API over the store.
package apiserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

const maxBodyBytes = 4 << 20

type Status struct {
	Kind       string `json:"kind"`
	APIVersion string `json:"apiVersion"`
	Status     string `json:"status"`
	Message    string `json:"message"`
	Reason     string `json:"reason,omitempty"`
	Code       int    `json:"code"`
}

type Server struct {
	st *store.Store
}

func New(st *store.Store) *Server { return &Server{st: st} }

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("POST /api/v1/{resource}", s.create)
	mux.HandleFunc("GET /api/v1/{resource}", s.listOrWatch)
	mux.HandleFunc("GET /api/v1/{resource}/{name}", s.get)
	mux.HandleFunc("PUT /api/v1/{resource}/{name}", s.update)
	mux.HandleFunc("DELETE /api/v1/{resource}/{name}", s.delete)
	mux.HandleFunc("PATCH /api/v1/{resource}/{name}", s.patch)
	mux.HandleFunc("PUT /api/v1/{resource}/{name}/status", s.updateStatus)
	mux.HandleFunc("POST /api/v1/workloads/{name}/binding", s.bind)
	mux.HandleFunc("POST /api/v1/deployments/{name}/rollback", s.rollback)
	return mux
}

func kindFor(resource string) (string, bool) {
	for _, k := range []string{api.KindWorkload, api.KindDeployment, api.KindNode, api.KindLease} {
		if api.Plural(k) == resource {
			return k, true
		}
	}
	return "", false
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeRaw(w http.ResponseWriter, code int, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func writeError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	reason := "InternalError"
	var msg string
	switch {
	case errors.Is(err, store.ErrNotFound):
		code, reason, msg = http.StatusNotFound, "NotFound", err.Error()
	case errors.Is(err, store.ErrExists):
		code, reason, msg = http.StatusConflict, "AlreadyExists", err.Error()
	case errors.Is(err, store.ErrInvalid):
		code, reason, msg = http.StatusUnprocessableEntity, "Invalid", err.Error()
	case store.IsConflict(err):
		code, reason, msg = http.StatusConflict, "Conflict", err.Error()
	default:
		msg = err.Error()
	}
	writeJSON(w, code, Status{Kind: "Status", APIVersion: api.APIVersion, Status: "Failure", Message: msg, Reason: reason, Code: code})
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil {
		writeError(w, fmt.Errorf("read body: %w", err))
		return nil, false
	}
	if len(body) == 0 {
		writeError(w, fmt.Errorf("%w: empty body", store.ErrInvalid))
		return nil, false
	}
	return body, true
}

func validateTyped(kind string, raw []byte) error {
	obj := api.NewForKind(kind)
	if obj == nil {
		return fmt.Errorf("unknown kind %q", kind)
	}
	if err := json.Unmarshal(raw, obj); err != nil {
		return fmt.Errorf("%w: %v", store.ErrInvalid, err)
	}
	if err := api.Validate(obj); err != nil {
		return fmt.Errorf("%w: %v", store.ErrInvalid, err)
	}
	return nil
}

// ensureKind fills kind/apiVersion when a client omits them.
func ensureKind(kind string, raw []byte) ([]byte, error) {
	var probe struct {
		Kind       string `json:"kind"`
		APIVersion string `json:"apiVersion"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, fmt.Errorf("%w: %v", store.ErrInvalid, err)
	}
	if probe.Kind != "" && probe.Kind != kind {
		return nil, fmt.Errorf("%w: body kind %q does not match %q", store.ErrInvalid, probe.Kind, kind)
	}
	if probe.Kind == kind && probe.APIVersion == api.APIVersion {
		return raw, nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%w: %v", store.ErrInvalid, err)
	}
	m["kind"] = kind
	m["apiVersion"] = api.APIVersion
	return json.Marshal(m)
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindFor(r.PathValue("resource"))
	if !ok {
		writeError(w, fmt.Errorf("%w: unknown resource", store.ErrInvalid))
		return
	}
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	raw, err := ensureKind(kind, body)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := validateTyped(kind, raw); err != nil {
		writeError(w, err)
		return
	}
	stored, err := s.st.Create(r.Context(), kind, raw)
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusCreated, stored)
}

type listMeta struct {
	ResourceVersion uint64 `json:"resourceVersion"`
}

type listResponse struct {
	Kind       string            `json:"kind"`
	APIVersion string            `json:"apiVersion"`
	Metadata   listMeta          `json:"metadata"`
	Items      []json.RawMessage `json:"items"`
}

func parseSelector(raw string) map[string]string {
	sel := map[string]string{}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.Contains(part, "!=") {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 {
			sel[kv[0]] = kv[1]
		}
	}
	return sel
}

func matchesLabels(raw []byte, sel map[string]string) bool {
	if len(sel) == 0 {
		return true
	}
	var probe struct {
		Metadata struct {
			Labels map[string]string `json:"labels"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return false
	}
	for k, v := range sel {
		if probe.Metadata.Labels[k] != v {
			return false
		}
	}
	return true
}

func (s *Server) listOrWatch(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindFor(r.PathValue("resource"))
	if !ok {
		writeError(w, fmt.Errorf("%w: unknown resource", store.ErrInvalid))
		return
	}
	sel := parseSelector(r.URL.Query().Get("labelSelector"))
	if r.URL.Query().Get("watch") == "" {
		items, maxRV, err := s.st.List(r.Context(), kind)
		if err != nil {
			writeError(w, err)
			return
		}
		filtered := make([]json.RawMessage, 0, len(items))
		for _, it := range items {
			if matchesLabels(it, sel) {
				filtered = append(filtered, it)
			}
		}
		writeJSON(w, http.StatusOK, listResponse{Kind: "List", APIVersion: api.APIVersion, Metadata: listMeta{ResourceVersion: maxRV}, Items: filtered})
		return
	}
	s.watch(w, r, kind, sel)
}

func (s *Server) watch(w http.ResponseWriter, r *http.Request, kind string, sel map[string]string) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, errors.New("streaming unsupported"))
		return
	}
	q := r.URL.Query()
	rv := uint64(0)
	if v := q.Get("resourceVersion"); v != "" {
		parsed, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeError(w, fmt.Errorf("%w: bad resourceVersion", store.ErrInvalid))
			return
		}
		rv = parsed
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	enc := json.NewEncoder(w)
	send := func(ev store.Event) bool {
		if ev.Type != store.EventError && !matchesLabels(ev.Object, sel) {
			return true
		}
		if err := enc.Encode(ev); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}
	if rv == 0 {
		items, maxRV, err := s.st.List(r.Context(), kind)
		if err != nil {
			writeError(w, err)
			return
		}
		for _, it := range items {
			if !matchesLabels(it, sel) {
				continue
			}
			var probe struct {
				Metadata api.ObjectMeta `json:"metadata"`
			}
			_ = json.Unmarshal(it, &probe)
			if !send(store.Event{Type: store.EventAdded, RV: probe.Metadata.ResourceVersion, Object: it}) {
				return
			}
		}
		rv = maxRV
	}
	watcher := s.st.Watch(r.Context(), kind, rv)
	defer watcher.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-watcher.Events:
			if !ok {
				return
			}
			if !send(ev) {
				return
			}
			if ev.Type == store.EventError {
				return
			}
		}
	}
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindFor(r.PathValue("resource"))
	if !ok {
		writeError(w, fmt.Errorf("%w: unknown resource", store.ErrInvalid))
		return
	}
	raw, err := s.st.Get(r.Context(), kind, r.PathValue("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusOK, raw)
}

func (s *Server) update(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindFor(r.PathValue("resource"))
	if !ok {
		writeError(w, fmt.Errorf("%w: unknown resource", store.ErrInvalid))
		return
	}
	name := r.PathValue("name")
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	raw, err := ensureKind(kind, body)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := validateTyped(kind, raw); err != nil {
		writeError(w, err)
		return
	}
	stored, err := s.st.Update(r.Context(), kind, name, raw)
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusOK, stored)
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindFor(r.PathValue("resource"))
	if !ok {
		writeError(w, fmt.Errorf("%w: unknown resource", store.ErrInvalid))
		return
	}
	raw, err := s.st.Delete(r.Context(), kind, r.PathValue("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusOK, raw)
}

func (s *Server) patch(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindFor(r.PathValue("resource"))
	if !ok {
		writeError(w, fmt.Errorf("%w: unknown resource", store.ErrInvalid))
		return
	}
	name := r.PathValue("name")
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	cur, err := s.st.Get(r.Context(), kind, name)
	if err != nil {
		writeError(w, err)
		return
	}
	merged, err := mergePatch(cur, body)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := validateTyped(kind, merged); err != nil {
		writeError(w, err)
		return
	}
	stored, err := s.st.Update(r.Context(), kind, name, merged)
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusOK, stored)
}

func (s *Server) updateStatus(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindFor(r.PathValue("resource"))
	if !ok {
		writeError(w, fmt.Errorf("%w: unknown resource", store.ErrInvalid))
		return
	}
	name := r.PathValue("name")
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	var probe struct {
		Metadata api.ObjectMeta  `json:"metadata"`
		Status   json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		writeError(w, fmt.Errorf("%w: %v", store.ErrInvalid, err))
		return
	}
	stored, err := s.st.UpdateStatus(r.Context(), kind, name, probe.Status, probe.Metadata.ResourceVersion)
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusOK, stored)
}

func (s *Server) bind(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	var b api.Binding
	if err := json.Unmarshal(body, &b); err != nil {
		writeError(w, fmt.Errorf("%w: %v", store.ErrInvalid, err))
		return
	}
	if err := api.ValidateName(b.NodeName); err != nil {
		writeError(w, fmt.Errorf("%w: %v", store.ErrInvalid, err))
		return
	}
	raw, err := s.st.Get(r.Context(), api.KindWorkload, name)
	if err != nil {
		writeError(w, err)
		return
	}
	var wl api.Workload
	if err := json.Unmarshal(raw, &wl); err != nil {
		writeError(w, err)
		return
	}
	switch {
	case wl.Spec.NodeName == b.NodeName:
		writeRaw(w, http.StatusOK, raw)
		return
	case wl.Spec.NodeName != "" && wl.Status.Phase == api.PhaseRunning:
		writeError(w, fmt.Errorf("%w: workload %s is already running on %s", store.ErrInvalid, name, wl.Spec.NodeName))
		return
	}
	wl.Spec.NodeName = b.NodeName
	wl.Status.Phase = api.PhaseScheduled
	wl.Status.NodeName = b.NodeName
	wl.Status.Reason, wl.Status.Message = "Scheduled", ""
	wl.Status.Conditions = setCondition(wl.Status.Conditions, api.Condition{
		Type: api.ConditionScheduled, Status: "True", Reason: "Bound",
		Message: "bound to node " + b.NodeName, LastTransitionTime: nowUTC(),
	})
	spec, err := json.Marshal(wl.Spec)
	if err != nil {
		writeError(w, err)
		return
	}
	status, err := json.Marshal(wl.Status)
	if err != nil {
		writeError(w, err)
		return
	}
	stored, err := s.st.UpdateSpecAndStatus(r.Context(), api.KindWorkload, name, spec, status, wl.Metadata.ResourceVersion)
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusOK, stored)
}

func (s *Server) rollback(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	var req api.RollbackRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, fmt.Errorf("%w: %v", store.ErrInvalid, err))
		return
	}
	raw, err := s.st.Get(r.Context(), api.KindDeployment, name)
	if err != nil {
		writeError(w, err)
		return
	}
	var d api.Deployment
	if err := json.Unmarshal(raw, &d); err != nil {
		writeError(w, err)
		return
	}
	target := req.Revision
	if target == 0 {
		for i := len(d.Status.History) - 1; i >= 0; i-- {
			if d.Status.History[i].Revision != d.Status.CurrentRevision {
				target = d.Status.History[i].Revision
				break
			}
		}
	}
	if target == 0 || target == d.Status.CurrentRevision {
		writeError(w, fmt.Errorf("%w: no previous revision to roll back to", store.ErrInvalid))
		return
	}
	var rec *api.RevisionRecord
	for i := range d.Status.History {
		if d.Status.History[i].Revision == target {
			rec = &d.Status.History[i]
			break
		}
	}
	if rec == nil {
		writeError(w, fmt.Errorf("%w: revision %d not in history", store.ErrInvalid, target))
		return
	}
	d.Spec.Template = rec.Template
	d.Spec.Paused = false
	if d.Metadata.Annotations == nil {
		d.Metadata.Annotations = map[string]string{}
	}
	d.Metadata.Annotations["skiff.io/rolled-back-from"] = strconv.FormatInt(d.Status.CurrentRevision, 10)
	updated, err := json.Marshal(d)
	if err != nil {
		writeError(w, err)
		return
	}
	stored, err := s.st.Update(r.Context(), api.KindDeployment, name, updated)
	if err != nil {
		writeError(w, err)
		return
	}
	writeRaw(w, http.StatusOK, stored)
}
