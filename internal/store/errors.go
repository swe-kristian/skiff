// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"fmt"
)

var (
	ErrNotFound = errors.New("not found")
	ErrExists   = errors.New("already exists")
	ErrInvalid  = errors.New("invalid")
)

// ConflictError reports an optimistic concurrency failure and carries the
// resource version the caller should re-read.
type ConflictError struct {
	CurrentRV uint64
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("conflict: current resourceVersion is %d", e.CurrentRV)
}

func IsConflict(err error) bool {
	var ce *ConflictError
	return errors.As(err, &ce)
}

func IsExists(err error) bool { return errors.Is(err, ErrExists) }

func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }
