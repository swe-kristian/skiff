// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package store implements the control plane state store on top of bbolt.
//
// Every object is kept as a JSON document keyed by name inside a per-kind
// bucket. A single global counter in the meta bucket produces resource
// versions, so versions are comparable across kinds and a watch cursor is a
// plain uint64.
package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/swe-kristian/skiff/internal/api"
)

var (
	metaBucket = []byte("_meta")
	rvKey      = []byte("resourceVersion")
)

type document struct {
	Kind       string          `json:"kind"`
	APIVersion string          `json:"apiVersion"`
	Metadata   api.ObjectMeta  `json:"metadata"`
	Spec       json.RawMessage `json:"spec"`
	Status     json.RawMessage `json:"status,omitempty"`
}

// Store is safe for concurrent use. Writes serialize through bbolt's single
// writer; reads never block writes.
type Store struct {
	db  *bolt.DB
	hub *hub
}

func Open(path string) (*Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 10 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("open bbolt %s: %w", path, err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(metaBucket); err != nil {
			return err
		}
		_, err := tx.Bucket(metaBucket).CreateBucketIfNotExists(rvKey)
		return err
	})
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("init meta bucket: %w", err)
	}
	return &Store{db: db, hub: newHub()}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func kindBucket(kind string) []byte { return []byte("k:" + kind) }

func decode(raw []byte) (*document, error) {
	var d document
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, fmt.Errorf("decode document: %w", err)
	}
	return &d, nil
}

func encode(d *document) ([]byte, error) {
	b, err := json.Marshal(d)
	if err != nil {
		return nil, fmt.Errorf("encode document: %w", err)
	}
	return b, nil
}

// nextRV must be called inside a write transaction.
func nextRV(tx *bolt.Tx) (uint64, error) {
	b := tx.Bucket(metaBucket).Bucket(rvKey)
	var rv uint64
	if v := b.Get(rvKey); v != nil {
		rv = jsonToUint64(v)
	}
	rv++
	if err := b.Put(rvKey, uint64ToJSON(rv)); err != nil {
		return 0, err
	}
	return rv, nil
}

func jsonToUint64(b []byte) uint64 {
	var v uint64
	_ = json.Unmarshal(b, &v)
	return v
}

func uint64ToJSON(v uint64) []byte {
	b, _ := json.Marshal(v)
	return b
}

func getDoc(tx *bolt.Tx, kind, name string) (*document, []byte, error) {
	b := tx.Bucket(kindBucket(kind))
	if b == nil {
		return nil, nil, ErrNotFound
	}
	raw := b.Get([]byte(name))
	if raw == nil {
		return nil, nil, ErrNotFound
	}
	d, err := decode(raw)
	if err != nil {
		return nil, nil, err
	}
	return d, raw, nil
}

// Create stores a new object. The submitted document must not carry a
// resource version.
func (s *Store) Create(ctx context.Context, kind string, raw []byte) ([]byte, error) {
	d, err := decode(raw)
	if err != nil {
		return nil, err
	}
	if d.Kind == "" {
		d.Kind = kind
	}
	if d.APIVersion == "" {
		d.APIVersion = api.APIVersion
	}
	if d.Metadata.ResourceVersion != 0 {
		return nil, fmt.Errorf("%w: create with resourceVersion set", ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var stored []byte
	err = s.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(kindBucket(kind))
		if err != nil {
			return err
		}
		if b.Get([]byte(d.Metadata.Name)) != nil {
			return ErrExists
		}
		rv, err := nextRV(tx)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		d.Metadata.ResourceVersion = rv
		d.Metadata.Generation = 1
		d.Metadata.CreationTimestamp = now
		if d.Metadata.UID == "" {
			d.Metadata.UID = newUID()
		}
		stored, err = encode(d)
		if err != nil {
			return err
		}
		return b.Put([]byte(d.Metadata.Name), stored)
	})
	if err != nil {
		return nil, err
	}
	s.hub.publish(kind, Event{Type: EventAdded, RV: d.Metadata.ResourceVersion, Object: stored})
	return stored, nil
}

// Update replaces spec and metadata. The submitted resource version must
// match the stored one, which is the optimistic concurrency gate.
func (s *Store) Update(ctx context.Context, kind, name string, raw []byte) ([]byte, error) {
	d, err := decode(raw)
	if err != nil {
		return nil, err
	}
	if d.Metadata.Name != name {
		return nil, fmt.Errorf("%w: body name %q does not match %q", ErrInvalid, d.Metadata.Name, name)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var stored []byte
	var evType string
	err = s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(kindBucket(kind))
		if b == nil {
			return ErrNotFound
		}
		cur, _, err := getDoc(tx, kind, name)
		if err != nil {
			return err
		}
		if d.Metadata.ResourceVersion == 0 || d.Metadata.ResourceVersion != cur.Metadata.ResourceVersion {
			return &ConflictError{CurrentRV: cur.Metadata.ResourceVersion}
		}
		rv, err := nextRV(tx)
		if err != nil {
			return err
		}
		d.Kind, d.APIVersion = cur.Kind, cur.APIVersion
		d.Metadata.ResourceVersion = rv
		d.Metadata.UID = cur.Metadata.UID
		d.Metadata.CreationTimestamp = cur.Metadata.CreationTimestamp
		if string(d.Spec) != string(cur.Spec) {
			d.Metadata.Generation = cur.Metadata.Generation + 1
		} else {
			d.Metadata.Generation = cur.Metadata.Generation
		}
		// A spec update cannot rewrite status; status changes go through UpdateStatus.
		d.Status = cur.Status
		stored, err = encode(d)
		if err != nil {
			return err
		}
		evType = EventModified
		return b.Put([]byte(name), stored)
	})
	if err != nil {
		return nil, err
	}
	s.hub.publish(kind, Event{Type: evType, RV: d.Metadata.ResourceVersion, Object: stored})
	return stored, nil
}

// UpdateStatus replaces only the status stanza.
func (s *Store) UpdateStatus(ctx context.Context, kind, name string, status json.RawMessage, expectedRV uint64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var stored []byte
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(kindBucket(kind))
		if b == nil {
			return ErrNotFound
		}
		cur, _, err := getDoc(tx, kind, name)
		if err != nil {
			return err
		}
		if expectedRV != cur.Metadata.ResourceVersion {
			return &ConflictError{CurrentRV: cur.Metadata.ResourceVersion}
		}
		rv, err := nextRV(tx)
		if err != nil {
			return err
		}
		cur.Metadata.ResourceVersion = rv
		cur.Status = status
		stored, err = encode(cur)
		if err != nil {
			return err
		}
		return b.Put([]byte(name), stored)
	})
	if err != nil {
		return nil, err
	}
	s.hub.publish(kind, Event{Type: EventModified, RV: jsonToUint64RV(stored), Object: stored})
	return stored, nil
}

// UpdateSpecAndStatus replaces spec and status atomically, used by the
// scheduler binding and by eviction, which must move a workload back to
// Pending in one resource version.
func (s *Store) UpdateSpecAndStatus(ctx context.Context, kind, name string, spec, status json.RawMessage, expectedRV uint64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var stored []byte
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(kindBucket(kind))
		if b == nil {
			return ErrNotFound
		}
		cur, _, err := getDoc(tx, kind, name)
		if err != nil {
			return err
		}
		if expectedRV != cur.Metadata.ResourceVersion {
			return &ConflictError{CurrentRV: cur.Metadata.ResourceVersion}
		}
		rv, err := nextRV(tx)
		if err != nil {
			return err
		}
		cur.Metadata.ResourceVersion = rv
		if string(spec) != string(cur.Spec) {
			cur.Metadata.Generation = cur.Metadata.Generation + 1
		}
		cur.Spec, cur.Status = spec, status
		stored, err = encode(cur)
		if err != nil {
			return err
		}
		return b.Put([]byte(name), stored)
	})
	if err != nil {
		return nil, err
	}
	s.hub.publish(kind, Event{Type: EventModified, RV: jsonToUint64RV(stored), Object: stored})
	return stored, nil
}

func jsonToUint64RV(raw []byte) uint64 {
	d, err := decode(raw)
	if err != nil {
		return 0
	}
	return d.Metadata.ResourceVersion
}

func (s *Store) Get(ctx context.Context, kind, name string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []byte
	err := s.db.View(func(tx *bolt.Tx) error {
		_, raw, err := getDoc(tx, kind, name)
		if err != nil {
			return err
		}
		out = append([]byte(nil), raw...)
		return nil
	})
	return out, err
}

func (s *Store) List(ctx context.Context, kind string) ([][]byte, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	var out [][]byte
	var maxRV uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(kindBucket(kind))
		if b == nil {
			return nil
		}
		return b.ForEach(func(_, v []byte) error {
			out = append(out, append([]byte(nil), v...))
			if d, err := decode(v); err == nil && d.Metadata.ResourceVersion > maxRV {
				maxRV = d.Metadata.ResourceVersion
			}
			return nil
		})
	})
	return out, maxRV, err
}

func (s *Store) Delete(ctx context.Context, kind, name string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var deleted []byte
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(kindBucket(kind))
		if b == nil {
			return ErrNotFound
		}
		d, _, err := getDoc(tx, kind, name)
		if err != nil {
			return err
		}
		rv, err := nextRV(tx)
		if err != nil {
			return err
		}
		d.Metadata.ResourceVersion = rv
		deleted, err = encode(d)
		if err != nil {
			return err
		}
		return b.Delete([]byte(name))
	})
	if err != nil {
		return nil, err
	}
	s.hub.publish(kind, Event{Type: EventDeleted, RV: jsonToUint64RV(deleted), Object: deleted})
	return deleted, nil
}

// Watch streams events for a kind with resource version greater than
// sinceRV. Callers list first and pass the returned maxRV as sinceRV.
func (s *Store) Watch(ctx context.Context, kind string, sinceRV uint64) *Watcher {
	return s.hub.watch(ctx, kind, sinceRV)
}

func newUID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
