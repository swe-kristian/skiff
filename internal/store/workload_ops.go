// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/swe-kristian/skiff/internal/api"
)

func nowStamp() time.Time { return time.Now().UTC().Truncate(time.Second) }

// Bind assigns a pending workload to a node in one transaction. The spec and
// status move together so a watcher never observes a bound workload that is
// not Scheduled.
func (s *Store) Bind(ctx context.Context, name, node string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var stored []byte
	err := s.db.Update(func(tx *bolt.Tx) error {
		d, _, err := getDoc(tx, api.KindWorkload, name)
		if err != nil {
			return err
		}
		var spec api.WorkloadSpec
		if err := json.Unmarshal(d.Spec, &spec); err != nil {
			return fmt.Errorf("decode spec: %w", err)
		}
		if spec.NodeName == node {
			stored, err = encode(d)
			return err
		}
		if spec.NodeName != "" && spec.NodeName != node {
			return fmt.Errorf("%w: workload %s already bound to %s", ErrInvalid, name, spec.NodeName)
		}
		var status api.WorkloadStatus
		if len(d.Status) > 0 {
			if err := json.Unmarshal(d.Status, &status); err != nil {
				return fmt.Errorf("decode status: %w", err)
			}
		}
		spec.NodeName = node
		status.Phase = api.PhaseScheduled
		status.NodeName = node
		status.Reason, status.Message = "Scheduled", ""
		status.Conditions = upsertCondition(status.Conditions, api.Condition{
			Type: api.ConditionScheduled, Status: "True", Reason: "Bound", Message: "bound to node " + node,
		})
		rv, err := nextRV(tx)
		if err != nil {
			return err
		}
		d.Metadata.ResourceVersion = rv
		d.Metadata.Generation++
		if d.Spec, err = json.Marshal(spec); err != nil {
			return err
		}
		if d.Status, err = json.Marshal(status); err != nil {
			return err
		}
		stored, err = encode(d)
		if err != nil {
			return err
		}
		return tx.Bucket(kindBucket(api.KindWorkload)).Put([]byte(name), stored)
	})
	if err != nil {
		return nil, err
	}
	s.hub.publish(api.KindWorkload, Event{Type: EventModified, RV: jsonToUint64RV(stored), Object: stored})
	return stored, nil
}

// EvictWorkload returns a bound workload to the pending queue. It is used
// for preemption and for node failure recovery.
func (s *Store) EvictWorkload(ctx context.Context, name, reason, message string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var stored []byte
	err := s.db.Update(func(tx *bolt.Tx) error {
		d, _, err := getDoc(tx, api.KindWorkload, name)
		if err != nil {
			return err
		}
		var spec api.WorkloadSpec
		if err := json.Unmarshal(d.Spec, &spec); err != nil {
			return fmt.Errorf("decode spec: %w", err)
		}
		if spec.NodeName == "" {
			stored, err = encode(d)
			return err
		}
		var status api.WorkloadStatus
		if len(d.Status) > 0 {
			if err := json.Unmarshal(d.Status, &status); err != nil {
				return fmt.Errorf("decode status: %w", err)
			}
		}
		spec.NodeName = ""
		status.Phase = api.PhaseEvicted
		status.NodeName = ""
		status.Reason, status.Message = reason, message
		status.Conditions = upsertCondition(status.Conditions, api.Condition{
			Type: "Evicted", Status: "True", Reason: reason, Message: message,
		})
		rv, err := nextRV(tx)
		if err != nil {
			return err
		}
		d.Metadata.ResourceVersion = rv
		d.Metadata.Generation++
		if d.Spec, err = json.Marshal(spec); err != nil {
			return err
		}
		if d.Status, err = json.Marshal(status); err != nil {
			return err
		}
		stored, err = encode(d)
		if err != nil {
			return err
		}
		return tx.Bucket(kindBucket(api.KindWorkload)).Put([]byte(name), stored)
	})
	if err != nil {
		return nil, err
	}
	s.hub.publish(api.KindWorkload, Event{Type: EventModified, RV: jsonToUint64RV(stored), Object: stored})
	return stored, nil
}

func upsertCondition(conds []api.Condition, c api.Condition) []api.Condition {
	c.LastTransitionTime = nowStamp()
	for i := range conds {
		if conds[i].Type == c.Type {
			if conds[i].Status == c.Status {
				c.LastTransitionTime = conds[i].LastTransitionTime
			}
			conds[i] = c
			return conds
		}
	}
	return append(conds, c)
}
