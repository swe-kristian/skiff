// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// Event mirrors the server's watch stream record.
type Event struct {
	Type   string          `json:"type"`
	RV     uint64          `json:"resourceVersion"`
	Object json.RawMessage `json:"object"`
}

// WatchOptions configures a watch stream.
type WatchOptions struct {
	Resource        string
	ResourceVersion uint64
	LabelSelector   string
}

// Watch streams events and calls fn for each. It returns when the server
// closes the stream, fn returns an error, or ctx is canceled. Callers are
// expected to relist and call Watch again with the new resource version.
func (c *Client) Watch(ctx context.Context, opts WatchOptions, fn func(Event) error) error {
	path := fmt.Sprintf("%s/api/v1/%s?watch=1&resourceVersion=%d", c.Base, opts.Resource, opts.ResourceVersion)
	if opts.LabelSelector != "" {
		path += "&labelSelector=" + opts.LabelSelector
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/x-ndjson")
	hc := &http.Client{}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("watch %s: http %d", opts.Resource, resp.StatusCode)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 16<<20)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var ev Event
		if err := json.Unmarshal(line, &ev); err != nil {
			return fmt.Errorf("decode watch event: %w", err)
		}
		if err := fn(ev); err != nil {
			return err
		}
		if ev.Type == "ERROR" {
			return fmt.Errorf("watch error: %s", string(ev.Object))
		}
	}
	if err := sc.Err(); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

// ListAndWatch lists, then keeps watching. On stream termination it lists
// again and resumes from the listed resource version. It only returns when
// ctx is canceled or fn returns a fatal error.
func (c *Client) ListAndWatch(ctx context.Context, resource, labelSelector string, fn func(Event) error) error {
	for ctx.Err() == nil {
		var list struct {
			Metadata struct {
				ResourceVersion uint64 `json:"resourceVersion"`
			} `json:"metadata"`
			Items []json.RawMessage `json:"items"`
		}
		q := ""
		if labelSelector != "" {
			q = "?labelSelector=" + labelSelector
		}
		if err := c.do(ctx, http.MethodGet, "/api/v1/"+resource+q, nil, &list); err != nil {
			return err
		}
		for _, it := range list.Items {
			var probe struct {
				Metadata struct {
					ResourceVersion uint64 `json:"resourceVersion"`
				} `json:"metadata"`
			}
			_ = json.Unmarshal(it, &probe)
			if err := fn(Event{Type: "ADDED", RV: probe.Metadata.ResourceVersion, Object: it}); err != nil {
				return err
			}
		}
		err := c.Watch(ctx, WatchOptions{Resource: resource, ResourceVersion: list.Metadata.ResourceVersion, LabelSelector: labelSelector}, fn)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return nil
}

func ParseRV(s string) uint64 {
	v, _ := strconv.ParseUint(s, 10, 64)
	return v
}
