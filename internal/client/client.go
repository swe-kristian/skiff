// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package client is a small typed client for the skiff HTTP API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

type APIError struct {
	Code    int    `json:"code"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

func (e *APIError) Error() string {
	return fmt.Sprintf("api error %d %s: %s", e.Code, e.Reason, e.Message)
}

func IsNotFound(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Code == http.StatusNotFound
}

func IsConflict(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Code == http.StatusConflict
}

type Client struct {
	Base string
	HC   *http.Client
}

func New(base string) *Client {
	return &Client{Base: base, HC: &http.Client{Timeout: 30 * time.Second}}
}

func (c *Client) do(ctx context.Context, method, path string, body []byte, out any) error {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HC.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		var ae APIError
		if json.Unmarshal(data, &ae) == nil && ae.Message != "" {
			return &ae
		}
		return &APIError{Code: resp.StatusCode, Reason: resp.Status, Message: string(data)}
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func (c *Client) Get(ctx context.Context, resource, name string, out any) error {
	return c.do(ctx, http.MethodGet, "/api/v1/"+resource+"/"+name, nil, out)
}

func (c *Client) List(ctx context.Context, resource string, out any) error {
	return c.do(ctx, http.MethodGet, "/api/v1/"+resource, nil, out)
}

func (c *Client) Create(ctx context.Context, resource string, obj, out any) error {
	b, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/api/v1/"+resource, b, out)
}

func (c *Client) Update(ctx context.Context, resource, name string, obj, out any) error {
	b, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPut, "/api/v1/"+resource+"/"+name, b, out)
}

func (c *Client) UpdateStatus(ctx context.Context, resource, name string, obj, out any) error {
	b, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPut, "/api/v1/"+resource+"/"+name+"/status", b, out)
}

func (c *Client) Delete(ctx context.Context, resource, name string) error {
	return c.do(ctx, http.MethodDelete, "/api/v1/"+resource+"/"+name, nil, nil)
}

func (c *Client) Patch(ctx context.Context, resource, name string, patch, out any) error {
	b, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPatch, "/api/v1/"+resource+"/"+name, b, out)
}

func (c *Client) Bind(ctx context.Context, workload, node string) error {
	b, err := json.Marshal(map[string]string{"nodeName": node})
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/api/v1/workloads/"+workload+"/binding", b, nil)
}

func (c *Client) Rollback(ctx context.Context, deployment string, revision int64, out any) error {
	b, err := json.Marshal(map[string]int64{"revision": revision})
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/api/v1/deployments/"+deployment+"/rollback", b, out)
}
