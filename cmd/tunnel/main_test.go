package main

import (
	"context"
	"testing"
)

func TestRunVersionAndParsing(t *testing.T) {
	if err := run(context.Background(), []string{"--version"}); err != nil {
		t.Fatalf("--version failed: %v", err)
	}
	ports, err := parsePortList("8080, 9090,")
	if err != nil || len(ports) != 2 || ports[0] != 8080 || ports[1] != 9090 {
		t.Fatalf("unexpected ports: %v err=%v", ports, err)
	}
	if _, err := parsePortList("70000"); err == nil {
		t.Fatalf("expected out-of-range port to fail")
	}
}
