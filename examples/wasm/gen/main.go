// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Command gen writes hello.wasm, a minimal WASI command module that prints
// one line through fd_write and exits. The module is hand encoded so the
// repository does not depend on a wasm toolchain.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: gen <output.wasm>")
		os.Exit(2)
	}
	mod := module()
	if err := os.WriteFile(os.Args[1], mod, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %s (%d bytes)\n", os.Args[1], len(mod))
}

func module() []byte {
	msg := "hello from skiff wasm\n"
	b := []byte{
		0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
		0x01, 0x0c, 0x02,
		0x60, 0x00, 0x00,
		0x60, 0x04, 0x7f, 0x7f, 0x7f, 0x7f, 0x01, 0x7f,
		0x02, 0x23, 0x01,
	}
	b = append(b, 0x16)
	b = append(b, "wasi_snapshot_preview1"...)
	b = append(b, 0x08)
	b = append(b, "fd_write"...)
	b = append(b, 0x00, 0x01)
	b = append(b, 0x03, 0x02, 0x01, 0x00)
	b = append(b, 0x05, 0x03, 0x01, 0x00, 0x01)
	b = append(b, 0x07, 0x13, 0x02, 0x06)
	b = append(b, "memory"...)
	b = append(b, 0x02, 0x00, 0x06)
	b = append(b, "_start"...)
	b = append(b, 0x00, 0x01)
	code := []byte{0x00, 0x41, 0x01, 0x41, 0x08, 0x41, 0x01, 0x41, 0x14, 0x10, 0x00, 0x1a, 0x0b}
	b = append(b, 0x0a, byte(2+len(code)), 0x01, byte(len(code)))
	b = append(b, code...)
	segment := []byte{0x10, 0x00, 0x00, 0x00, byte(len(msg)), 0x00, 0x00, 0x00}
	segment = append(segment, msg...)
	data := []byte{0x01, 0x00, 0x41, 0x08, 0x0b, byte(len(segment))}
	data = append(data, segment...)
	b = append(b, 0x0b, byte(len(data)))
	b = append(b, data...)
	return b
}
