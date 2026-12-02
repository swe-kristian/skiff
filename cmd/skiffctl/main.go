// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Command skiffctl manages skiff resources: apply, get, describe, scale,
// rollout, logs, exec, and delete.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/swe-kristian/skiff/internal/api"
	"github.com/swe-kristian/skiff/internal/client"
)

func defaultServer() string {
	if v := os.Getenv("SKIFF_SERVER"); v != "" {
		return v
	}
	return "http://127.0.0.1:7480"
}

func newFlagSet(name string) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	server := fs.String("server", defaultServer(), "control plane URL")
	return fs, server
}

func usage() {
	fmt.Fprint(os.Stderr, `skiffctl controls the skiff cluster.

Usage:
  skiffctl apply -f FILE
  skiffctl get (workloads|deployments|nodes|leases) [NAME] [-w]
  skiffctl describe (workload|deployment|node|lease) NAME
  skiffctl scale DEPLOYMENT --replicas N
  skiffctl rollout (status|undo|pause|resume|history) DEPLOYMENT [--to-revision N]
  skiffctl logs WORKLOAD [--tail N]
  skiffctl exec WORKLOAD -- COMMAND [ARGS...]
  skiffctl delete (workload|deployment|node|lease) NAME
`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "apply":
		err = cmdApply(args)
	case "get":
		err = cmdGet(args)
	case "describe":
		err = cmdDescribe(args)
	case "scale":
		err = cmdScale(args)
	case "rollout":
		err = cmdRollout(args)
	case "logs":
		err = cmdLogs(args)
	case "exec":
		err = cmdExec(args)
	case "delete":
		err = cmdDelete(args)
	case "help", "-h", "--help":
		usage()
		return
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func singular(resource string) (string, bool) {
	switch strings.ToLower(resource) {
	case "workloads", "workload", "wl":
		return api.Plural(api.KindWorkload), true
	case "deployments", "deployment", "deploy":
		return api.Plural(api.KindDeployment), true
	case "nodes", "node", "no":
		return api.Plural(api.KindNode), true
	case "leases", "lease":
		return api.Plural(api.KindLease), true
	}
	return "", false
}

func cmdApply(args []string) error {
	fs, server := newFlagSet("apply")
	file := fs.String("f", "", "file with JSON or YAML documents (required)")
	fs.Parse(args)
	if *file == "" {
		return fmt.Errorf("apply requires -f FILE")
	}
	data, err := os.ReadFile(*file)
	if err != nil {
		return err
	}
	c := client.New(*server)
	docs, err := splitDocuments(data)
	if err != nil {
		return err
	}
	if len(docs) == 0 {
		return fmt.Errorf("no documents in %s", *file)
	}
	for _, doc := range docs {
		if err := applyDocument(context.Background(), c, doc); err != nil {
			return err
		}
	}
	return nil
}

func splitDocuments(data []byte) ([]map[string]any, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var docs []map[string]any
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse document: %w", err)
		}
		if len(doc) == 0 {
			continue
		}
		docs = append(docs, doc)
	}
	return docs, nil
}

func applyDocument(ctx context.Context, c *client.Client, doc map[string]any) error {
	kind, _ := doc["kind"].(string)
	resource := api.Plural(kind)
	if resource == "" {
		return fmt.Errorf("document has no skiff kind (Workload, Deployment, Node, Lease)")
	}
	meta, _ := doc["metadata"].(map[string]any)
	name, _ := meta["name"].(string)
	if name == "" {
		return fmt.Errorf("%s document has no metadata.name", kind)
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	var created json.RawMessage
	err = c.Create(ctx, resource, json.RawMessage(raw), &created)
	switch {
	case err == nil:
		fmt.Printf("%s/%s created\n", resource, name)
		return nil
	case client.IsConflict(err):
		var current json.RawMessage
		if err := c.Get(ctx, resource, name, &current); err != nil {
			return err
		}
		var curDoc map[string]any
		if err := json.Unmarshal(current, &curDoc); err != nil {
			return err
		}
		curMeta, _ := curDoc["metadata"].(map[string]any)
		if meta != nil {
			meta["resourceVersion"] = curMeta["resourceVersion"]
		}
		raw, err = json.Marshal(doc)
		if err != nil {
			return err
		}
		if err := c.Update(ctx, resource, name, json.RawMessage(raw), nil); err != nil {
			return err
		}
		fmt.Printf("%s/%s configured\n", resource, name)
		return nil
	}
	return err
}

func cmdGet(args []string) error {
	fs, server := newFlagSet("get")
	watch := fs.Bool("w", false, "watch for changes")
	output := fs.String("o", "table", "output format: table or json")
	fs.Parse(args)
	if fs.NArg() < 1 {
		return fmt.Errorf("get requires a resource")
	}
	resource, ok := singular(fs.Arg(0))
	if !ok {
		return fmt.Errorf("unknown resource %q", fs.Arg(0))
	}
	name := ""
	if fs.NArg() > 1 {
		name = fs.Arg(1)
	}
	c := client.New(*server)
	if *watch {
		return watchResource(context.Background(), c, resource)
	}
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if name != "" {
		var raw json.RawMessage
		if err := c.Get(context.Background(), resource, name, &raw); err != nil {
			return err
		}
		list.Items = []json.RawMessage{raw}
	} else if err := c.List(context.Background(), resource, &list); err != nil {
		return err
	}
	if *output == "json" {
		for _, it := range list.Items {
			var pretty bytes.Buffer
			if json.Indent(&pretty, it, "", "  ") == nil {
				fmt.Println(pretty.String())
			}
		}
		return nil
	}
	printTable(resource, list.Items)
	return nil
}

func printTable(resource string, items []json.RawMessage) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	switch resource {
	case "workloads":
		fmt.Fprintln(w, "NAME\tSTATUS\tNODE\tRESTARTS\tPRIORITY\tAGE")
		for _, it := range items {
			var wl api.Workload
			if json.Unmarshal(it, &wl) != nil {
				continue
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%s\n", wl.Metadata.Name, wl.Status.Phase,
				orDash(wl.Spec.NodeName), wl.Status.RestartCount, wl.Spec.Priority, age(wl.Metadata.CreationTimestamp))
		}
	case "deployments":
		fmt.Fprintln(w, "NAME\tREADY\tUP-TO-DATE\tAVAILABLE\tREVISION\tPAUSED\tAGE")
		for _, it := range items {
			var d api.Deployment
			if json.Unmarshal(it, &d) != nil {
				continue
			}
			paused := "False"
			if d.Spec.Paused {
				paused = "True"
			}
			fmt.Fprintf(w, "%s\t%d/%d\t%d\t%d\t%d\t%s\t%s\n", d.Metadata.Name, d.Status.AvailableReplicas,
				d.Spec.Replicas, d.Status.UpdatedReplicas, d.Status.AvailableReplicas, d.Status.CurrentRevision,
				paused, age(d.Metadata.CreationTimestamp))
		}
	case "nodes":
		fmt.Fprintln(w, "NAME\tSTATUS\tMILLICPU\tMEMORY-MB\tPODS\tZONE\tAGE")
		for _, it := range items {
			var n api.Node
			if json.Unmarshal(it, &n) != nil {
				continue
			}
			status := "NotReady"
			for _, cond := range n.Status.Conditions {
				if cond.Type == api.ConditionReady && cond.Status == "True" {
					status = "Ready"
				}
			}
			fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\t%s\t%s\n", n.Metadata.Name, status,
				n.Status.Allocatable.MilliCPU, n.Status.Allocatable.MemoryMB, n.Status.Allocatable.Pods,
				orDash(n.Metadata.Labels["topology.skiff.io/zone"]), age(n.Metadata.CreationTimestamp))
		}
	case "leases":
		fmt.Fprintln(w, "NAME\tHOLDER\tDURATION\tRENEW-AGE")
		for _, it := range items {
			var l api.Lease
			if json.Unmarshal(it, &l) != nil {
				continue
			}
			renewAge := "never"
			if l.Spec.RenewTime != nil {
				renewAge = age(*l.Spec.RenewTime)
			}
			fmt.Fprintf(w, "%s\t%s\t%ds\t%s\n", l.Metadata.Name, orDash(l.Spec.HolderIdentity), l.Spec.LeaseDurationSeconds, renewAge)
		}
	}
	w.Flush()
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func age(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	d := time.Since(t)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	default:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
}

func watchResource(ctx context.Context, c *client.Client, resource string) error {
	return c.ListAndWatch(ctx, resource, "", func(ev client.Event) error {
		var probe struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				NodeName string `json:"nodeName"`
			} `json:"spec"`
			Status struct {
				Phase string `json:"phase"`
			} `json:"status"`
		}
		_ = json.Unmarshal(ev.Object, &probe)
		fmt.Printf("[%s] %s/%s %s %s\n", ev.Type, resource, probe.Metadata.Name, orDash(probe.Status.Phase), orDash(probe.Spec.NodeName))
		return nil
	})
}

func cmdDescribe(args []string) error {
	fs, server := newFlagSet("describe")
	fs.Parse(args)
	if fs.NArg() < 2 {
		return fmt.Errorf("describe requires a resource and name")
	}
	resource, ok := singular(fs.Arg(0))
	if !ok {
		return fmt.Errorf("unknown resource %q", fs.Arg(0))
	}
	name := fs.Arg(1)
	c := client.New(*server)
	var raw json.RawMessage
	if err := c.Get(context.Background(), resource, name, &raw); err != nil {
		return err
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return err
	}
	meta, _ := obj["metadata"].(map[string]any)
	kind, _ := obj["kind"].(string)
	fmt.Printf("Kind:       %s\n", kind)
	fmt.Printf("Name:       %s\n", name)
	fmt.Printf("Version:    %v\n", meta["resourceVersion"])
	fmt.Printf("Generation: %v\n", meta["generation"])
	fmt.Printf("Created:    %v\n", meta["creationTimestamp"])
	if labels, ok := meta["labels"].(map[string]any); ok && len(labels) > 0 {
		fmt.Printf("Labels:     %v\n", labels)
	}
	if ann, ok := meta["annotations"].(map[string]any); ok && len(ann) > 0 {
		fmt.Printf("Annotations:%v\n", ann)
	}
	if resource == "workloads" {
		describeWorkload(raw)
	}
	if resource == "deployments" {
		describeDeployment(raw)
	}
	printSection("Spec", obj["spec"])
	printSection("Status", obj["status"])
	return nil
}

func describeWorkload(raw json.RawMessage) {
	var wl api.Workload
	if json.Unmarshal(raw, &wl) != nil {
		return
	}
	fmt.Printf("Node:       %s\n", orDash(wl.Spec.NodeName))
	fmt.Printf("Priority:   %d\n", wl.Spec.Priority)
	fmt.Printf("Runtime:    %s\n", orDash(wl.Spec.Runtime))
	fmt.Printf("Resources:  %dm CPU, %dMB memory\n", wl.Spec.Resources.MilliCPU, wl.Spec.Resources.MemoryMB)
	fmt.Printf("Command:    %v\n", wl.Spec.Command)
}

func describeDeployment(raw json.RawMessage) {
	var d api.Deployment
	if json.Unmarshal(raw, &d) != nil {
		return
	}
	fmt.Printf("Replicas:   %d desired, %d updated, %d ready, %d available\n",
		d.Spec.Replicas, d.Status.UpdatedReplicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas)
	fmt.Printf("Strategy:   %s\n", orDash(d.Spec.Strategy.Type))
	fmt.Printf("Paused:     %v\n", d.Spec.Paused)
	fmt.Printf("Revision:   %d\n", d.Status.CurrentRevision)
	fmt.Println("Conditions:")
	for _, cond := range d.Status.Conditions {
		fmt.Printf("  %s: %s (%s) %s\n", cond.Type, cond.Status, cond.Reason, cond.Message)
	}
	fmt.Println("History:")
	for _, h := range d.Status.History {
		fmt.Printf("  revision %d created %s\n", h.Revision, h.CreatedAt.Format(time.RFC3339))
	}
}

func printSection(name string, v any) {
	if v == nil {
		return
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return
	}
	fmt.Printf("%s:\n%s\n", name, string(b))
}

func cmdScale(args []string) error {
	fs, server := newFlagSet("scale")
	replicas := fs.Int64("replicas", -1, "desired replicas (required)")
	fs.Parse(args)
	if fs.NArg() < 1 || *replicas < 0 {
		return fmt.Errorf("scale requires a deployment and --replicas N")
	}
	c := client.New(*server)
	var out json.RawMessage
	if err := c.Patch(context.Background(), api.Plural(api.KindDeployment), fs.Arg(0),
		map[string]any{"spec": map[string]any{"replicas": *replicas}}, &out); err != nil {
		return err
	}
	fmt.Printf("deployment/%s scaled to %d\n", fs.Arg(0), *replicas)
	return nil
}

func cmdRollout(args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("rollout requires status|undo|pause|resume|history and a deployment")
	}
	action, deployment := args[0], args[1]
	fs, server := newFlagSet("rollout " + action)
	toRevision := fs.Int64("to-revision", 0, "revision to roll back to; 0 means previous")
	timeout := fs.Duration("timeout", 2*time.Minute, "status timeout")
	fs.Parse(args[2:])
	c := client.New(*server)
	switch action {
	case "status":
		return rolloutStatus(context.Background(), c, deployment, *timeout)
	case "undo":
		var out json.RawMessage
		if err := c.Rollback(context.Background(), deployment, *toRevision, &out); err != nil {
			return err
		}
		fmt.Printf("deployment/%s rolled back\n", deployment)
		return nil
	case "pause":
		return patchPaused(c, deployment, true)
	case "resume":
		return patchPaused(c, deployment, false)
	case "history":
		var raw json.RawMessage
		if err := c.Get(context.Background(), api.Plural(api.KindDeployment), deployment, &raw); err != nil {
			return err
		}
		var d api.Deployment
		if err := json.Unmarshal(raw, &d); err != nil {
			return err
		}
		fmt.Printf("deployment/%s revision %d\n", deployment, d.Status.CurrentRevision)
		for _, h := range d.Status.History {
			marker := ""
			if h.Revision == d.Status.CurrentRevision {
				marker = " <current>"
			}
			fmt.Printf("  revision %d created %s%s\n", h.Revision, h.CreatedAt.Format(time.RFC3339), marker)
		}
		return nil
	}
	return fmt.Errorf("unknown rollout action %q", action)
}

func patchPaused(c *client.Client, deployment string, paused bool) error {
	var out json.RawMessage
	if err := c.Patch(context.Background(), api.Plural(api.KindDeployment), deployment,
		map[string]any{"spec": map[string]any{"paused": paused}}, &out); err != nil {
		return err
	}
	fmt.Printf("deployment/%s %s\n", deployment, map[bool]string{true: "paused", false: "resumed"}[paused])
	return nil
}

func rolloutStatus(ctx context.Context, c *client.Client, deployment string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastLine string
	for {
		var raw json.RawMessage
		if err := c.Get(ctx, api.Plural(api.KindDeployment), deployment, &raw); err != nil {
			return err
		}
		var d api.Deployment
		if err := json.Unmarshal(raw, &d); err != nil {
			return err
		}
		var progressing, available *api.Condition
		for i := range d.Status.Conditions {
			switch d.Status.Conditions[i].Type {
			case "Progressing":
				progressing = &d.Status.Conditions[i]
			case "Available":
				available = &d.Status.Conditions[i]
			}
		}
		line := fmt.Sprintf("deployment/%s: %d/%d updated, %d available", deployment,
			d.Status.UpdatedReplicas, d.Spec.Replicas, d.Status.AvailableReplicas)
		if line != lastLine {
			fmt.Println(line)
			lastLine = line
		}
		if progressing != nil && progressing.Reason == "RolloutComplete" {
			fmt.Printf("deployment \"%s\" successfully rolled out\n", deployment)
			return nil
		}
		if progressing != nil && progressing.Status == "False" {
			fmt.Printf("deployment \"%s\" rollout stalled: %s (%s)\n", deployment, progressing.Message, progressing.Reason)
			return fmt.Errorf("rollout stalled: %s", progressing.Message)
		}
		if available != nil && available.Status == "False" && d.Status.AvailableReplicas == 0 && time.Now().After(deadline) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for deployment %s rollout", deployment)
		}
		time.Sleep(300 * time.Millisecond)
	}
	return nil
}

func cmdLogs(args []string) error {
	fs, server := newFlagSet("logs")
	tail := fs.Int("tail", 100, "number of lines")
	fs.Parse(args)
	if fs.NArg() < 1 {
		return fmt.Errorf("logs requires a workload name")
	}
	c := client.New(*server)
	addr, err := agentAddress(context.Background(), c, fs.Arg(0))
	if err != nil {
		return err
	}
	resp, err := http.Get(fmt.Sprintf("%s/agent/logs/%s?tail=%d", addr, fs.Arg(0), *tail))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var out struct {
		Lines []string `json:"lines"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	for _, line := range out.Lines {
		fmt.Println(line)
	}
	return nil
}

func agentAddress(ctx context.Context, c *client.Client, workload string) (string, error) {
	var raw json.RawMessage
	if err := c.Get(ctx, api.Plural(api.KindWorkload), workload, &raw); err != nil {
		return "", err
	}
	var wl api.Workload
	if err := json.Unmarshal(raw, &wl); err != nil {
		return "", err
	}
	if wl.Spec.NodeName == "" {
		return "", fmt.Errorf("workload %s is not scheduled", workload)
	}
	var nodeRaw json.RawMessage
	if err := c.Get(ctx, api.Plural(api.KindNode), wl.Spec.NodeName, &nodeRaw); err != nil {
		return "", err
	}
	var node api.Node
	if err := json.Unmarshal(nodeRaw, &node); err != nil {
		return "", err
	}
	addr := node.Status.Addresses["agent"]
	if addr == "" {
		return "", fmt.Errorf("node %s has no agent address", wl.Spec.NodeName)
	}
	return strings.TrimSuffix(addr, "/"), nil
}

func cmdExec(args []string) error {
	fs, server := newFlagSet("exec")
	timeout := fs.Int("timeout", 30, "exec timeout in seconds")
	fs.Parse(args)
	rest := fs.Args()
	if len(rest) < 1 {
		return fmt.Errorf("exec requires a workload name")
	}
	workload := rest[0]
	command := rest[1:]
	if len(command) > 0 && command[0] == "--" {
		command = command[1:]
	}
	if len(command) == 0 {
		return fmt.Errorf("exec requires a command after the workload name")
	}
	c := client.New(*server)
	addr, err := agentAddress(context.Background(), c, workload)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{"command": command, "timeoutSeconds": *timeout})
	if err != nil {
		return err
	}
	resp, err := http.Post(fmt.Sprintf("%s/agent/exec/%s", addr, workload), "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var out struct {
		Output   string `json:"output"`
		ExitCode int    `json:"exitCode"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	fmt.Print(out.Output)
	if out.ExitCode != 0 {
		os.Exit(out.ExitCode)
	}
	return nil
}

func cmdDelete(args []string) error {
	fs, server := newFlagSet("delete")
	fs.Parse(args)
	if fs.NArg() < 2 {
		return fmt.Errorf("delete requires a resource and name")
	}
	resource, ok := singular(fs.Arg(0))
	if !ok {
		return fmt.Errorf("unknown resource %q", fs.Arg(0))
	}
	c := client.New(*server)
	if err := c.Delete(context.Background(), resource, fs.Arg(1)); err != nil {
		return err
	}
	fmt.Printf("%s/%s deleted\n", resource, fs.Arg(1))
	return nil
}
