// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"crypto/sha256"
	"fmt"
	"regexp"
)

var nameExp = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// ValidateName enforces the DNS-1123 label shape used for every resource.
func ValidateName(name string) error {
	if !nameExp.MatchString(name) {
		return fmt.Errorf("invalid name %q: must match %s", name, nameExp.String())
	}
	return nil
}

func sha256Sum(b []byte) []byte {
	h := sha256.Sum256(b)
	return h[:]
}

// Validate checks invariants the store relies on.
func Validate(obj Object) error {
	meta := obj.GetObjectMeta()
	if meta == nil {
		return fmt.Errorf("object has no metadata")
	}
	if err := ValidateName(meta.Name); err != nil {
		return err
	}
	switch o := obj.(type) {
	case *Workload:
		return validateWorkload(o)
	case *Deployment:
		return validateDeployment(o)
	case *Node:
		if o.Status.Allocatable.Pods < 0 || o.Status.Capacity.Pods < 0 {
			return fmt.Errorf("node %s: negative capacity", o.Metadata.Name)
		}
	case *Lease:
		if o.Spec.LeaseDurationSeconds <= 0 {
			return fmt.Errorf("lease %s: leaseDurationSeconds must be positive", o.Metadata.Name)
		}
	}
	return nil
}

func validateWorkload(w *Workload) error {
	switch w.Spec.Runtime {
	case "", "process":
		if len(w.Spec.Command) == 0 {
			return fmt.Errorf("workload %s: process runtime requires spec.command", w.Metadata.Name)
		}
	case "wasm":
		if w.Spec.WasmModule == "" {
			return fmt.Errorf("workload %s: wasm runtime requires spec.wasmModule", w.Metadata.Name)
		}
	default:
		return fmt.Errorf("workload %s: unknown runtime %q", w.Metadata.Name, w.Spec.Runtime)
	}
	if w.Spec.Resources.MilliCPU < 0 || w.Spec.Resources.MemoryMB < 0 {
		return fmt.Errorf("workload %s: negative resource request", w.Metadata.Name)
	}
	if w.Spec.TerminationGracePeriodSeconds < 0 {
		return fmt.Errorf("workload %s: negative termination grace period", w.Metadata.Name)
	}
	return nil
}

func validateDeployment(d *Deployment) error {
	if d.Spec.Replicas < 0 {
		return fmt.Errorf("deployment %s: negative replicas", d.Metadata.Name)
	}
	if len(d.Spec.Template.Spec.Command) == 0 && d.Spec.Template.Spec.Runtime != "wasm" {
		return fmt.Errorf("deployment %s: template requires spec.command", d.Metadata.Name)
	}
	if d.Spec.Template.Spec.Runtime == "wasm" && d.Spec.Template.Spec.WasmModule == "" {
		return fmt.Errorf("deployment %s: wasm template requires spec.wasmModule", d.Metadata.Name)
	}
	if d.Spec.Strategy.Type != "" && d.Spec.Strategy.Type != "RollingUpdate" && d.Spec.Strategy.Type != "Recreate" {
		return fmt.Errorf("deployment %s: unknown strategy %q", d.Metadata.Name, d.Spec.Strategy.Type)
	}
	if d.Spec.Strategy.RollingUpdate != nil {
		ru := d.Spec.Strategy.RollingUpdate
		if ru.MaxUnavailable.Type != "" && ru.MaxUnavailable.Type != "Int" && ru.MaxUnavailable.Type != "Percent" {
			return fmt.Errorf("deployment %s: bad maxUnavailable type", d.Metadata.Name)
		}
		if ru.MaxSurge.Type != "" && ru.MaxSurge.Type != "Int" && ru.MaxSurge.Type != "Percent" {
			return fmt.Errorf("deployment %s: bad maxSurge type", d.Metadata.Name)
		}
	}
	return nil
}
