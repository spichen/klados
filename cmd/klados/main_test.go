package main

import (
	"testing"
)

func TestRun_VersionAndError(t *testing.T) {
	if err := run([]string{"version"}); err != nil {
		t.Fatalf("run version failed: %v", err)
	}
	if err := run([]string{"unknown-subcommand"}); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
}
