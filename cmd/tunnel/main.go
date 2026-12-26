package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/spichen/klados/internal/tunnel"
	"github.com/spichen/klados/internal/version"
)

func parsePortList(raw string) ([]int32, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []int32
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		p, err := strconv.Atoi(part)
		if err != nil || p <= 0 || p > 65535 {
			return nil, fmt.Errorf("invalid port %q", part)
		}
		out = append(out, int32(p))
	}
	return out, nil
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func run(ctx context.Context, args []string) error {
	var (
		mode            string
		service         string
		controlAddr     string
		probeAddr       string
		portsRaw        string
		syncDir         string
		mountPathsRaw   string
		redactEnvRaw    string
		blockFileExport bool
		showVersion     bool
	)

	fs := flag.NewFlagSet("klados-tunnel", flag.ContinueOnError)
	fs.StringVar(&mode, "mode", envOrDefault("KLADOS_TUNNEL_MODE", "tunnel"), "Tunnel server mode: tunnel or sync.")
	fs.StringVar(&service, "service", envOrDefault("KLADOS_TUNNEL_SERVICE", ""), "Logical target service name.")
	fs.StringVar(&controlAddr, "control-addr", envOrDefault("KLADOS_TUNNEL_CONTROL_ADDR", fmt.Sprintf("127.0.0.1:%d", tunnel.DefaultControlPort)), "Loopback-only control listen address.")
	fs.StringVar(&probeAddr, "probe-addr", envOrDefault("KLADOS_TUNNEL_PROBE_ADDR", fmt.Sprintf(":%d", tunnel.DefaultProbePort)), "HTTP probe listen address for /healthz and /readyz.")
	fs.StringVar(&portsRaw, "ports", os.Getenv("KLADOS_TUNNEL_PORTS"), "Comma-separated ingress ports to forward in tunnel mode.")
	fs.StringVar(&syncDir, "sync-dir", os.Getenv("KLADOS_TUNNEL_SYNC_DIR"), "Writable workspace directory in sync mode.")
	fs.StringVar(&mountPathsRaw, "mount-paths", os.Getenv("KLADOS_TUNNEL_MOUNT_PATHS"), "Comma-separated container mount paths allowed for file export.")
	fs.StringVar(&redactEnvRaw, "redact-env", os.Getenv("KLADOS_TUNNEL_REDACT_ENV"), "Comma-separated env var glob patterns stripped before export.")
	fs.BoolVar(&blockFileExport, "block-file-export", strings.EqualFold(os.Getenv("KLADOS_TUNNEL_BLOCK_FILE_EXPORT"), "true"), "Deny mounted file export RPCs.")
	fs.BoolVar(&showVersion, "version", false, "Print version and exit.")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if showVersion {
		fmt.Printf("klados-tunnel %s\n", version.String())
		return nil
	}

	ports, err := parsePortList(portsRaw)
	if err != nil {
		return err
	}
	token := strings.TrimSpace(os.Getenv("KLADOS_TUNNEL_TOKEN"))
	srv, err := tunnel.NewServer(tunnel.ServerConfig{
		Mode:              mode,
		Service:           service,
		ControlAddr:       controlAddr,
		ProbeAddr:         probeAddr,
		Token:             token,
		Ports:             ports,
		SyncDir:           syncDir,
		AllowedMountPaths: splitCSV(mountPathsRaw),
		BlockFileExport:   blockFileExport,
		RedactEnvPatterns: splitCSV(redactEnvRaw),
		Logger:            log.Printf,
	})
	if err != nil {
		return err
	}
	log.Printf("klados-tunnel %s starting (mode=%s service=%s control=%s probe=%s ports=%v syncDir=%s)",
		version.String(), mode, service, controlAddr, probeAddr, ports, syncDir)
	return srv.Start(ctx)
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatalf("klados-tunnel: %v", err)
	}
}
