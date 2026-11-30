package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunRejectsFIFOWithoutBlocking(t *testing.T) {
	mkfifo, err := exec.LookPath("mkfifo")
	if err != nil {
		t.Skip("requires mkfifo")
	}
	dir := t.TempDir()
	usage := filepath.Join(dir, "usage.json")
	prices := filepath.Join(dir, "prices.json")
	fifo := filepath.Join(dir, "input.fifo")
	if out, err := exec.Command(mkfifo, fifo).CombinedOutput(); err != nil {
		t.Fatalf("mkfifo: %v: %s", err, out)
	}
	if err := os.WriteFile(usage, []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(prices, []byte(`{"version":"v1","currency":"USD","rates":[]}`), 0600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"usage", []string{"--usage", fifo, "--prices", prices}, "invalid usage file:"},
		{"prices", []string{"--usage", usage, "--prices", fifo}, "invalid prices file:"},
		{"bindings", []string{"--usage", usage, "--prices", prices, "--price-bindings", fifo}, "invalid price bindings"},
		{"schedule", []string{"--schedule", fifo, "--from", "2026-11-21T00:00:00Z", "--to", "2026-11-21T01:00:00Z"}, "invalid schedule file:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A subprocess gives a blocked CLI a hard deadline.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			args := append([]string{"-test.run=^TestUsageCostCLIChild$", "--"}, tc.args...)
			cmd := exec.CommandContext(ctx, os.Args[0], args...)
			cmd.Env = append(os.Environ(), "TEST_USAGE_COST_FIFO_CHILD=1")
			out, err := cmd.Output()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 1 ||
				len(out) != 0 || !strings.Contains(string(exit.Stderr), tc.want) {
				t.Fatalf("expected prompt invalid-input exit; deadline=%v err=%v output=%q", ctx.Err(), err, out)
			}
		})
	}
}

func TestRunAcceptsRegularFileSymlinks(t *testing.T) {
	dir := t.TempDir()
	usage := filepath.Join(dir, "usage.json")
	prices := filepath.Join(dir, "prices.json")
	if err := os.WriteFile(usage, []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(prices, []byte(`{"version":"v1","currency":"USD","rates":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	usageLink := filepath.Join(dir, "usage-link.json")
	priceLink := filepath.Join(dir, "prices-link.json")
	if err := os.Symlink(usage, usageLink); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := os.Symlink(prices, priceLink); err != nil {
		t.Fatal(err)
	}
	var regular, linked bytes.Buffer
	if err := run([]string{"--usage", usage, "--prices", prices}, &regular); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"--usage", usageLink, "--prices", priceLink}, &linked); err != nil {
		t.Fatal(err)
	}
	if regular.Len() == 0 || !bytes.Equal(regular.Bytes(), linked.Bytes()) {
		t.Fatal("symlink-resolved regular files changed estimate output")
	}
}

func TestUsageCostCLIChild(t *testing.T) {
	if os.Getenv("TEST_USAGE_COST_FIFO_CHILD") != "1" {
		return
	}
	os.Args = append(os.Args[:1], os.Args[3:]...)
	main()
	t.Fatal("CLI unexpectedly succeeded")
}
