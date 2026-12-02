// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

const (
	LabelDeployment    = "skiff.io/deployment"
	AnnotationRevision = "skiff.io/revision"
)

// DeploymentController drives rolling updates. It owns workloads labeled
// with skiff.io/deployment and creates them at the current template
// revision, respecting maxSurge and maxUnavailable.
type DeploymentController struct {
	st          *store.Store
	deployments *Informer[*api.Deployment]
	workloads   *Informer[*api.Workload]
	queue       *Queue
	tombstones  map[string]struct{}
	mu          sync.Mutex
}

func NewDeploymentController(st *store.Store, deployments *Informer[*api.Deployment], workloads *Informer[*api.Workload], queue *Queue) *DeploymentController {
	return &DeploymentController{
		st:          st,
		deployments: deployments,
		workloads:   workloads,
		queue:       queue,
		tombstones:  map[string]struct{}{},
	}
}

func (c *DeploymentController) Setup() {
	c.deployments.AddEventHandler(func(d *api.Deployment, event string) {
		if event == store.EventDeleted {
			c.mu.Lock()
			c.tombstones[d.Metadata.Name] = struct{}{}
			c.mu.Unlock()
		}
		c.queue.Add("d/" + d.Metadata.Name)
	})
	c.workloads.AddEventHandler(func(w *api.Workload, event string) {
		if name := w.Metadata.Labels[LabelDeployment]; name != "" {
			c.queue.Add("d/" + name)
		}
	})
}

func (c *DeploymentController) Reconcile(ctx context.Context, name string) error {
	c.mu.Lock()
	_, tombstoned := c.tombstones[name]
	if tombstoned {
		delete(c.tombstones, name)
	}
	c.mu.Unlock()
	raw, err := c.st.Get(ctx, api.KindDeployment, name)
	if err != nil {
		if store.IsNotFound(err) && tombstoned {
			return c.deleteOwnedWorkloads(ctx, name)
		}
		return ignoreNotFound(err)
	}
	var d api.Deployment
	if err := json.Unmarshal(raw, &d); err != nil {
		return fmt.Errorf("decode deployment %s: %w", name, err)
	}
	reconciled, err := c.scale(ctx, &d)
	if err != nil {
		return err
	}
	return c.updateStatus(ctx, reconciled)
}

func ignoreNotFound(err error) error {
	if store.IsNotFound(err) {
		return nil
	}
	return err
}

func (c *DeploymentController) deleteOwnedWorkloads(ctx context.Context, deployment string) error {
	for _, w := range c.workloads.List() {
		if w.Metadata.Labels[LabelDeployment] != deployment {
			continue
		}
		if _, err := c.st.Delete(ctx, api.KindWorkload, w.Metadata.Name); err != nil && !store.IsNotFound(err) {
			return err
		}
	}
	return nil
}

type ownedWorkloads struct {
	all      []*api.Workload
	current  []*api.Workload
	old      []*api.Workload
	ready    int32
	availNew int32
}

func terminal(w *api.Workload) bool {
	return w.Status.Phase == api.PhaseSucceeded || w.Status.Phase == api.PhaseFailed
}

func readyWorkload(w *api.Workload) bool { return w.Status.Phase == api.PhaseRunning }

func availableWorkload(w *api.Workload, minReadySeconds int32) bool {
	if w.Status.Phase != api.PhaseRunning || w.Status.StartedAt == nil {
		return false
	}
	return time.Since(*w.Status.StartedAt) >= time.Duration(minReadySeconds)*time.Second
}

func (c *DeploymentController) classify(d *api.Deployment) (*ownedWorkloads, int32) {
	rev := d.Status.CurrentRevision
	ow := &ownedWorkloads{}
	for _, w := range c.ownedWorkloads(d.Metadata.Name) {
		if w.Metadata.Labels[LabelDeployment] != d.Metadata.Name || terminal(w) {
			continue
		}
		ow.all = append(ow.all, w)
		if w.Metadata.Annotations[AnnotationRevision] == strconv.FormatInt(rev, 10) {
			ow.current = append(ow.current, w)
			if availableWorkload(w, d.Spec.MinReadySeconds) {
				ow.availNew++
			}
		} else {
			ow.old = append(ow.old, w)
		}
		if readyWorkload(w) {
			ow.ready++
		}
	}
	return ow, int32(len(ow.current))
}

// ownedWorkloads reads from the store rather than the informer cache: the
// controller creates workloads and must observe them on the next reconcile,
// otherwise concurrent reconciles over-create during the cache lag.
func (c *DeploymentController) ownedWorkloads(deployment string) []*api.Workload {
	raw, _, err := c.st.List(context.Background(), api.KindWorkload)
	if err != nil {
		return nil
	}
	var out []*api.Workload
	for _, r := range raw {
		var w api.Workload
		if json.Unmarshal(r, &w) != nil || w.Metadata.Labels[LabelDeployment] != deployment {
			continue
		}
		out = append(out, &w)
	}
	return out
}

func maxSurge(d *api.Deployment) int32 {
	if d.Spec.Strategy.RollingUpdate != nil && d.Spec.Strategy.RollingUpdate.MaxSurge.Type != "" {
		return d.Spec.Strategy.RollingUpdate.MaxSurge.ResolveCeil(d.Spec.Replicas)
	}
	return IntOrPercentDefault(25).ResolveCeil(d.Spec.Replicas)
}

func maxUnavailable(d *api.Deployment) int32 {
	if d.Spec.Strategy.RollingUpdate != nil && d.Spec.Strategy.RollingUpdate.MaxUnavailable.Type != "" {
		return d.Spec.Strategy.RollingUpdate.MaxUnavailable.Resolve(d.Spec.Replicas)
	}
	return IntOrPercentDefault(25).Resolve(d.Spec.Replicas)
}

func IntOrPercentDefault(p int32) api.IntOrPercent { return api.Percent(p) }

func (c *DeploymentController) scale(ctx context.Context, d *api.Deployment) (*api.Deployment, error) {
	if d.Spec.Paused {
		return d, nil
	}
	hash, err := api.TemplateHash(d.Spec.Template)
	if err != nil {
		return nil, err
	}
	if err := c.ensureRevision(d, hash); err != nil {
		return nil, err
	}
	ow, newCount := c.classify(d)
	desired := d.Spec.Replicas
	surge := maxSurge(d)
	unavail := maxUnavailable(d)
	maxTotal := desired + surge
	minAvailable := desired - unavail
	if minAvailable < 0 {
		minAvailable = 0
	}

	// Delete terminal workloads so replacements can be created.
	for _, w := range c.ownedWorkloads(d.Metadata.Name) {
		if w.Metadata.Labels[LabelDeployment] == d.Metadata.Name && terminal(w) {
			if _, err := c.st.Delete(ctx, api.KindWorkload, w.Metadata.Name); err != nil && !store.IsNotFound(err) {
				return nil, err
			}
		}
	}

	total := int32(len(ow.all))
	// Remove old-revision workloads that exceed the surge budget.
	sort.Slice(ow.old, func(i, j int) bool {
		ri, _ := strconv.ParseInt(ow.old[i].Metadata.Annotations[AnnotationRevision], 10, 64)
		rj, _ := strconv.ParseInt(ow.old[j].Metadata.Annotations[AnnotationRevision], 10, 64)
		if ri != rj {
			return ri < rj
		}
		return ow.old[i].Metadata.CreationTimestamp.Before(ow.old[j].Metadata.CreationTimestamp)
	})
	for _, w := range ow.old {
		if total <= maxTotal {
			break
		}
		if err := c.deleteWorkload(ctx, w); err != nil {
			return nil, err
		}
		total--
	}
	ow, newCount = c.classify(d)

	toCreate := desired - newCount
	if allowed := maxTotal - int32(len(ow.all)); toCreate > allowed {
		toCreate = allowed
	}
	if toCreate < 0 {
		toCreate = 0
	}
	for i := int32(0); i < toCreate; i++ {
		if err := c.createWorkload(ctx, d, hash); err != nil {
			return nil, err
		}
	}
	ow, _ = c.classify(d)

	// Scale down old revisions while availability stays above minAvailable.
	sort.Slice(ow.old, func(i, j int) bool {
		ri, _ := strconv.ParseInt(ow.old[i].Metadata.Annotations[AnnotationRevision], 10, 64)
		rj, _ := strconv.ParseInt(ow.old[j].Metadata.Annotations[AnnotationRevision], 10, 64)
		if ri != rj {
			return ri < rj
		}
		return ow.old[i].Metadata.CreationTimestamp.Before(ow.old[j].Metadata.CreationTimestamp)
	})
	readyAll := ow.ready
	for _, w := range ow.old {
		wasReady := readyWorkload(w)
		if wasReady && readyAll-1 < minAvailable {
			continue
		}
		if err := c.deleteWorkload(ctx, w); err != nil {
			return nil, err
		}
		if wasReady {
			readyAll--
		}
	}
	return d, nil
}

func (c *DeploymentController) deleteWorkload(ctx context.Context, w *api.Workload) error {
	if _, err := c.st.Delete(ctx, api.KindWorkload, w.Metadata.Name); err != nil && !store.IsNotFound(err) {
		return err
	}
	return nil
}

func (c *DeploymentController) createWorkload(ctx context.Context, d *api.Deployment, hash string) error {
	rev := d.Status.CurrentRevision
	labels := map[string]string{}
	for k, v := range d.Spec.Template.Metadata.Labels {
		labels[k] = v
	}
	labels[LabelDeployment] = d.Metadata.Name
	annotations := map[string]string{}
	for k, v := range d.Spec.Template.Metadata.Annotations {
		annotations[k] = v
	}
	annotations[AnnotationRevision] = strconv.FormatInt(rev, 10)
	annotations["skiff.io/template-hash"] = hash
	spec := d.Spec.Template.Spec
	spec.NodeName = ""
	w := &api.Workload{
		TypeMeta: api.TypeMeta{Kind: api.KindWorkload, APIVersion: api.APIVersion},
		Metadata: api.ObjectMeta{
			Name:        fmt.Sprintf("%s-%d-%s", d.Metadata.Name, rev, randSuffix()),
			Labels:      labels,
			Annotations: annotations,
		},
		Spec:   spec,
		Status: api.WorkloadStatus{Phase: api.PhasePending},
	}
	raw, err := json.Marshal(w)
	if err != nil {
		return err
	}
	_, err = c.st.Create(ctx, api.KindWorkload, raw)
	if store.IsExists(err) {
		return nil
	}
	return err
}

func (c *DeploymentController) ensureRevision(d *api.Deployment, hash string) error {
	if d.Status.CurrentRevision == 0 {
		d.Status.CurrentRevision = 1
		d.Status.History = []api.RevisionRecord{{Revision: 1, CreatedAt: time.Now().UTC(), Template: d.Spec.Template}}
		return nil
	}
	var current *api.RevisionRecord
	for i := range d.Status.History {
		if d.Status.History[i].Revision == d.Status.CurrentRevision {
			current = &d.Status.History[i]
			break
		}
	}
	if current != nil {
		curHash, err := api.TemplateHash(current.Template)
		if err != nil {
			return err
		}
		if curHash == hash {
			return nil
		}
	}
	next := d.Status.CurrentRevision + 1
	for i := range d.Status.History {
		if d.Status.History[i].Revision >= next {
			next = d.Status.History[i].Revision + 1
		}
	}
	d.Status.History = append(d.Status.History, api.RevisionRecord{Revision: next, CreatedAt: time.Now().UTC(), Template: d.Spec.Template})
	d.Status.CurrentRevision = next
	limit := d.Spec.RevisionHistoryLimit
	if limit <= 0 {
		limit = 10
	}
	if len(d.Status.History) > int(limit) {
		trimmed := d.Status.History[len(d.Status.History)-int(limit):]
		d.Status.History = trimmed
	}
	return nil
}

func (c *DeploymentController) updateStatus(ctx context.Context, d *api.Deployment) error {
	ow, newCount := c.classify(d)
	desired := d.Spec.Replicas
	unavail := maxUnavailable(d)
	minAvailable := desired - unavail
	if minAvailable < 0 {
		minAvailable = 0
	}
	var updatedReady int32
	for _, w := range ow.current {
		if availableWorkload(w, d.Spec.MinReadySeconds) {
			updatedReady++
		}
	}
	var available int32
	for _, w := range ow.all {
		if availableWorkload(w, d.Spec.MinReadySeconds) {
			available++
		}
	}
	complete := newCount == desired && updatedReady == desired && len(ow.old) == 0
	status := api.DeploymentStatus{
		ObservedGeneration:  d.Metadata.Generation,
		Replicas:            int32(len(ow.all)),
		UpdatedReplicas:     int32(newCount),
		ReadyReplicas:       ow.ready,
		AvailableReplicas:   available,
		UnavailableReplicas: desired - available,
		CurrentRevision:     d.Status.CurrentRevision,
		History:             d.Status.History,
	}
	if status.UnavailableReplicas < 0 {
		status.UnavailableReplicas = 0
	}
	now := time.Now().UTC().Truncate(time.Second)
	availStatus := "False"
	if available >= minAvailable || complete {
		availStatus = "True"
	}
	var prevProgressing *api.Condition
	for i := range d.Status.Conditions {
		if d.Status.Conditions[i].Type == "Progressing" {
			prevProgressing = &d.Status.Conditions[i]
		}
	}
	prog := api.Condition{Type: "Progressing", Status: "True", Reason: "ReplicaSetUpdated", Message: "rollout in progress", LastTransitionTime: now}
	switch {
	case d.Spec.Paused:
		prog = api.Condition{Type: "Progressing", Status: "False", Reason: "DeploymentPaused", Message: "deployment is paused", LastTransitionTime: now}
		if prevProgressing != nil && prevProgressing.Reason == "DeploymentPaused" {
			prog.LastTransitionTime = prevProgressing.LastTransitionTime
		}
	case complete:
		prog = api.Condition{Type: "Progressing", Status: "True", Reason: "RolloutComplete", Message: "deployment successfully rolled out", LastTransitionTime: now}
		if prevProgressing != nil && prevProgressing.Reason == "RolloutComplete" {
			prog.LastTransitionTime = prevProgressing.LastTransitionTime
		}
	default:
		deadline := time.Duration(d.Spec.ProgressDeadlineSeconds) * time.Second
		if deadline > 0 && prevProgressing != nil && prevProgressing.Reason != "RolloutComplete" &&
			now.Sub(prevProgressing.LastTransitionTime) > deadline {
			prog = api.Condition{Type: "Progressing", Status: "False", Reason: "ProgressDeadlineExceeded",
				Message: "rollout exceeded progressDeadlineSeconds", LastTransitionTime: prevProgressing.LastTransitionTime}
		} else if prevProgressing != nil && prevProgressing.Reason == "ReplicaSetUpdated" {
			prog.LastTransitionTime = prevProgressing.LastTransitionTime
		}
	}
	status.Conditions = []api.Condition{
		{Type: "Available", Status: availStatus, Reason: "MinimumReplicasAvailable", LastTransitionTime: now},
		prog,
	}
	if prevAvail := conditionOf(d.Status.Conditions, "Available"); prevAvail != nil && prevAvail.Status == availStatus {
		status.Conditions[0].LastTransitionTime = prevAvail.LastTransitionTime
	}
	raw, err := c.st.Get(ctx, api.KindDeployment, d.Metadata.Name)
	if err != nil {
		return ignoreNotFound(err)
	}
	var fresh api.Deployment
	if err := json.Unmarshal(raw, &fresh); err != nil {
		return err
	}
	prevStatusJSON, err := json.Marshal(fresh.Status)
	if err != nil {
		return err
	}
	statusJSON, err := json.Marshal(status)
	if err != nil {
		return err
	}
	if equalJSON(prevStatusJSON, statusJSON) {
		return nil
	}
	_, err = c.st.UpdateStatus(ctx, api.KindDeployment, d.Metadata.Name, statusJSON, fresh.Metadata.ResourceVersion)
	return err
}

func conditionOf(conds []api.Condition, t string) *api.Condition {
	for i := range conds {
		if conds[i].Type == t {
			return &conds[i]
		}
	}
	return nil
}

func equalJSON(a, b []byte) bool {
	var av, bv any
	if json.Unmarshal(a, &av) != nil || json.Unmarshal(b, &bv) != nil {
		return false
	}
	aj, _ := json.Marshal(av)
	bj, _ := json.Marshal(bv)
	return string(aj) == string(bj)
}

func randSuffix() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano()%100000, 10)
	}
	return hex.EncodeToString(b)
}
