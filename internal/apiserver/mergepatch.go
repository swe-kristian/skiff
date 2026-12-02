// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package apiserver

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/store"
)

func nowUTC() time.Time { return time.Now().UTC().Truncate(time.Second) }

func setCondition(conds []api.Condition, c api.Condition) []api.Condition {
	c.LastTransitionTime = nowUTC()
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

// mergePatch applies RFC 7386 JSON merge patch semantics. A null value
// removes the key, an object merges recursively, everything else replaces.
func mergePatch(target, patch []byte) ([]byte, error) {
	var t, p map[string]any
	if err := json.Unmarshal(target, &t); err != nil {
		return nil, fmt.Errorf("%w: %v", store.ErrInvalid, err)
	}
	if err := json.Unmarshal(patch, &p); err != nil {
		return nil, fmt.Errorf("%w: %v", store.ErrInvalid, err)
	}
	merged := mergeMaps(t, p)
	out, err := json.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("marshal merged patch: %w", err)
	}
	return out, nil
}

func mergeMaps(target, patch map[string]any) map[string]any {
	out := make(map[string]any, len(target))
	for k, v := range target {
		out[k] = v
	}
	for k, v := range patch {
		if v == nil {
			delete(out, k)
			continue
		}
		if pm, ok := v.(map[string]any); ok {
			if tm, ok := out[k].(map[string]any); ok {
				out[k] = mergeMaps(tm, pm)
				continue
			}
		}
		out[k] = v
	}
	return out
}
