package tunnel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// EgressDialFunc dials an in-cluster host:port through the tunnel.
type EgressDialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// ForwardEntry records one active local 127.0.0.1:<LocalPort> -> <RemoteHost>:<RemotePort> tunnel forward.
type ForwardEntry struct {
	Name       string
	RemoteHost string
	RemotePort int32
	LocalPort  int32
	Sources    []string
}

// Forwarder manages deduplicated loopback TCP listeners backed by an EgressDialFunc.
type Forwarder struct {
	dial EgressDialFunc

	mu        sync.Mutex
	byRemote  map[string]*forwardBinding
	listeners []net.Listener
	closed    bool
}

type forwardBinding struct {
	entry ForwardEntry
	ln    net.Listener
}

// NewForwarder constructs a local TCP forwarder manager.
func NewForwarder(dial EgressDialFunc) *Forwarder {
	return &Forwarder{
		dial:     dial,
		byRemote: make(map[string]*forwardBinding),
	}
}

// Ensure creates (or reuses) a loopback listener forwarding to remoteHost:remotePort.
func (f *Forwarder) Ensure(ctx context.Context, remoteHost string, remotePort int32, preferredLocal int32, source string) (int32, error) {
	if remoteHost == "" || remotePort <= 0 {
		return 0, fmt.Errorf("invalid forward target %s:%d", remoteHost, remotePort)
	}
	key := net.JoinHostPort(strings.ToLower(remoteHost), strconv.Itoa(int(remotePort)))

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return 0, errors.New("forwarder is closed")
	}
	if existing, ok := f.byRemote[key]; ok {
		if source != "" {
			found := false
			for _, s := range existing.entry.Sources {
				if s == source {
					found = true
					break
				}
			}
			if !found {
				existing.entry.Sources = append(existing.entry.Sources, source)
			}
		}
		port := existing.entry.LocalPort
		f.mu.Unlock()
		return port, nil
	}

	bindAddr := fmt.Sprintf("127.0.0.1:%d", preferredLocal)
	ln, err := net.Listen("tcp", bindAddr)
	if err != nil {
		f.mu.Unlock()
		return 0, fmt.Errorf("bind local forward %s for %s: %w", bindAddr, key, err)
	}
	tcpAddr := ln.Addr().(*net.TCPAddr)
	localPort := int32(tcpAddr.Port)
	entry := ForwardEntry{
		RemoteHost: remoteHost,
		RemotePort: remotePort,
		LocalPort:  localPort,
	}
	if source != "" {
		entry.Sources = []string{source}
	}
	f.byRemote[key] = &forwardBinding{entry: entry, ln: ln}
	f.listeners = append(f.listeners, ln)
	f.mu.Unlock()

	targetAddr := net.JoinHostPort(remoteHost, strconv.Itoa(int(remotePort)))
	go f.acceptLoop(ctx, ln, targetAddr)
	return localPort, nil
}

func (f *Forwarder) acceptLoop(ctx context.Context, ln net.Listener, targetAddr string) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		go func(c net.Conn) {
			remote, dialErr := f.dial(ctx, "tcp", targetAddr)
			if dialErr != nil {
				_ = c.Close()
				return
			}
			pipeConns(c, remote)
		}(conn)
	}
}

// Entries returns a deterministic snapshot of all active forwards.
func (f *Forwarder) Entries() []ForwardEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]ForwardEntry, 0, len(f.byRemote))
	for _, b := range f.byRemote {
		cp := b.entry
		cp.Sources = append([]string(nil), b.entry.Sources...)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RemoteHost != out[j].RemoteHost {
			return out[i].RemoteHost < out[j].RemoteHost
		}
		return out[i].RemotePort < out[j].RemotePort
	})
	return out
}

// Close closes all bound loopback forward listeners.
func (f *Forwarder) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	lns := f.listeners
	f.listeners = nil
	f.mu.Unlock()
	for _, ln := range lns {
		_ = ln.Close()
	}
	return nil
}

var schemeDefaultPorts = map[string]int32{
	"http":       80,
	"ws":         80,
	"https":      443,
	"wss":        443,
	"postgres":   5432,
	"postgresql": 5432,
	"redis":      6379,
	"rediss":     6379,
	"mysql":      3306,
	"mariadb":    3306,
	"mongodb":    27017,
	"amqp":       5672,
	"amqps":      5671,
	"nats":       4222,
	"kafka":      9092,
	"grpc":       50051,
	"grpcs":      443,
	"clickhouse": 9000,
	"memcached":  11211,
}

// IsClusterInternalHost determines whether host looks like a Kubernetes cluster-internal service DNS name
// (never localhost, never public internet domains like api.stripe.com).
func IsClusterInternalHost(host, baseNamespace string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "" {
		return false
	}
	if h == "localhost" || h == "127.0.0.1" || h == "::1" || h == "0.0.0.0" {
		return false
	}
	if strings.HasSuffix(h, ".svc") || strings.HasSuffix(h, ".svc.cluster.local") || strings.HasSuffix(h, ".cluster.local") {
		return true
	}
	if baseNamespace != "" {
		ns := strings.ToLower(baseNamespace)
		if strings.HasSuffix(h, "."+ns) || strings.HasSuffix(h, "."+ns+".svc") {
			return true
		}
	}
	// IP literals (e.g. Kubernetes ClusterIPs) are NOT rewritten blindly unless explicitly requested,
	// because public IPs or link-local metadata IPs shouldn't be hijacked.
	if net.ParseIP(h) != nil {
		return false
	}
	// Single-label DNS names without dots (e.g. "redis-prev-alice", "pg-prev-alice-rw", "billing")
	// resolve inside the pod's namespace search domain in Kubernetes.
	if !strings.Contains(h, ".") {
		return true
	}
	return false
}

// RewriteEnvOptions configures environment variable rewriting for local development.
type RewriteEnvOptions struct {
	BaseNamespace    string
	ExplicitForwards []previewv1alpha1.DevForwardSpec
	SkipKeys         map[string]struct{}
}

// RewriteEnv rewrites cluster-internal URLs, split *_HOST/*_PORT pairs, and broker lists in rawEnv
// to local loopback addresses allocated through fwd. External URLs (e.g. https://api.stripe.com) are preserved.
func RewriteEnv(
	ctx context.Context,
	rawEnv map[string]string,
	fwd *Forwarder,
	opts RewriteEnvOptions,
) (map[string]string, error) {
	out := make(map[string]string, len(rawEnv))
	for k, v := range rawEnv {
		out[k] = v
	}

	// Track explicitly requested forwards so they always bind and participate in rewriting.
	explicitHosts := make(map[string]int32, len(opts.ExplicitForwards))
	for _, ef := range opts.ExplicitForwards {
		if ef.Host == "" || ef.Port <= 0 {
			continue
		}
		src := ef.Name
		if src == "" {
			src = "explicit"
		}
		localPort, err := fwd.Ensure(ctx, ef.Host, ef.Port, ef.LocalPort, src)
		if err != nil {
			return nil, err
		}
		explicitHosts[strings.ToLower(ef.Host)+":"+strconv.Itoa(int(ef.Port))] = localPort
	}

	isRewritableHost := func(host string, port int32) bool {
		if _, ok := explicitHosts[strings.ToLower(host)+":"+strconv.Itoa(int(port))]; ok {
			return true
		}
		return IsClusterInternalHost(host, opts.BaseNamespace)
	}

	// Sort keys for deterministic allocation order.
	keys := make([]string, 0, len(rawEnv))
	for k := range rawEnv {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// Pass 1: URL values and comma-separated broker/URL lists.
	for _, k := range keys {
		if _, skip := opts.SkipKeys[k]; skip {
			continue
		}
		if shouldSkipEnvKey(k) {
			continue
		}
		val := rawEnv[k]
		if val == "" {
			continue
		}

		if strings.Contains(val, "://") {
			rewritten, changed, err := rewriteURLOrList(ctx, k, val, fwd, isRewritableHost)
			if err != nil {
				return nil, err
			}
			if changed {
				out[k] = rewritten
				continue
			}
		}

		// Comma-separated host:port broker lists or bare host:port for address-like keys.
		if isAddressEnvKey(k) {
			rewritten, changed, err := rewriteHostPortList(ctx, k, val, fwd, isRewritableHost)
			if err != nil {
				return nil, err
			}
			if changed {
				out[k] = rewritten
			}
		}
	}

	// Pass 2: Split *_HOST + *_PORT pairs (e.g. DB_HOST/DB_PORT, PGHOST/PGPORT, REDIS_HOST/REDIS_PORT).
	for _, k := range keys {
		if _, skip := opts.SkipKeys[k]; skip {
			continue
		}
		portKey, defaultPort, ok := matchingPortEnvKey(k, rawEnv)
		if !ok {
			continue
		}
		host := strings.TrimSpace(rawEnv[k])
		if host == "" || strings.Contains(host, "://") || strings.Contains(host, "/") {
			continue
		}
		port := defaultPort
		if portKey != "" {
			p, err := strconv.Atoi(strings.TrimSpace(rawEnv[portKey]))
			if err != nil || p <= 0 || p > 65535 {
				continue
			}
			port = int32(p)
		}
		if port <= 0 || !isRewritableHost(host, port) {
			continue
		}
		localPort, err := fwd.Ensure(ctx, host, port, 0, k)
		if err != nil {
			return nil, err
		}
		out[k] = "127.0.0.1"
		if portKey != "" {
			out[portKey] = strconv.Itoa(int(localPort))
		}
	}

	return out, nil
}

func shouldSkipEnvKey(key string) bool {
	// Never rewrite Kubernetes auto-injected service discovery vars that aren't app config,
	// or system vars like PATH / HOME / HOSTNAME / PWD / POD_IP.
	switch key {
	case "PATH", "HOME", "HOSTNAME", "PWD", "USER", "SHELL", "TERM", "LANG", "SHLVL",
		"KUBERNETES_SERVICE_HOST", "KUBERNETES_SERVICE_PORT", "KUBERNETES_SERVICE_PORT_HTTPS",
		"KUBERNETES_PORT", "KUBERNETES_PORT_443_TCP", "KUBERNETES_PORT_443_TCP_ADDR",
		"KUBERNETES_PORT_443_TCP_PORT", "KUBERNETES_PORT_443_TCP_PROTO":
		return true
	}
	return false
}

func isAddressEnvKey(key string) bool {
	upper := strings.ToUpper(key)
	for _, suffix := range []string{"_ADDR", "_ADDRESS", "_ENDPOINT", "_BROKERS", "_SERVERS", "_HOST_PORT"} {
		if strings.HasSuffix(upper, suffix) {
			return true
		}
	}
	return false
}

func matchingPortEnvKey(hostKey string, env map[string]string) (portKey string, defaultPort int32, ok bool) {
	upper := strings.ToUpper(hostKey)
	switch upper {
	case "PGHOST":
		if _, exists := env["PGPORT"]; exists {
			return "PGPORT", 5432, true
		}
		return "", 0, false
	}
	if !strings.HasSuffix(upper, "_HOST") {
		return "", 0, false
	}
	prefix := hostKey[:len(hostKey)-len("_HOST")]
	candidate := prefix + "_PORT"
	if _, exists := env[candidate]; exists {
		return candidate, 0, true
	}
	return "", 0, false
}

func rewriteURLOrList(
	ctx context.Context,
	envKey, rawVal string,
	fwd *Forwarder,
	isRewritable func(host string, port int32) bool,
) (string, bool, error) {
	parts := strings.Split(rawVal, ",")
	changedAny := false
	for i, part := range parts {
		trimmed := strings.TrimSpace(part)
		if !strings.Contains(trimmed, "://") {
			continue
		}
		u, err := url.Parse(trimmed)
		if err != nil || u.Scheme == "" || u.Host == "" {
			continue
		}
		scheme := strings.ToLower(u.Scheme)
		host := u.Hostname()
		if host == "" {
			continue
		}
		var port int32
		if ps := u.Port(); ps != "" {
			p, convErr := strconv.Atoi(ps)
			if convErr != nil || p <= 0 || p > 65535 {
				continue
			}
			port = int32(p)
		} else if dp, ok := schemeDefaultPorts[scheme]; ok {
			port = dp
		} else {
			continue
		}

		if !isRewritable(host, port) {
			continue
		}
		localPort, err := fwd.Ensure(ctx, host, port, 0, envKey)
		if err != nil {
			return "", false, err
		}
		u.Host = net.JoinHostPort("127.0.0.1", strconv.Itoa(int(localPort)))
		parts[i] = u.String()
		changedAny = true
	}
	if !changedAny {
		return rawVal, false, nil
	}
	return strings.Join(parts, ","), true, nil
}

func rewriteHostPortList(
	ctx context.Context,
	envKey, rawVal string,
	fwd *Forwarder,
	isRewritable func(host string, port int32) bool,
) (string, bool, error) {
	parts := strings.Split(rawVal, ",")
	changedAny := false
	for i, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" || strings.Contains(trimmed, "://") || strings.Contains(trimmed, "/") {
			continue
		}
		host, portStr, err := net.SplitHostPort(trimmed)
		if err != nil || host == "" {
			continue
		}
		p, err := strconv.Atoi(portStr)
		if err != nil || p <= 0 || p > 65535 {
			continue
		}
		port := int32(p)
		if !isRewritable(host, port) {
			continue
		}
		localPort, err := fwd.Ensure(ctx, host, port, 0, envKey)
		if err != nil {
			return "", false, err
		}
		parts[i] = net.JoinHostPort("127.0.0.1", strconv.Itoa(int(localPort)))
		changedAny = true
	}
	if !changedAny {
		return rawVal, false, nil
	}
	return strings.Join(parts, ","), true, nil
}

// MaterializeMountFiles fetches exportable mounted config files from the pod into destRoot (0700)
// and rewrites any environment variable values that exactly equal a materialized container file path
// or mount directory prefix.
func MaterializeMountFiles(
	ctx context.Context,
	cl *Client,
	mountFiles []string,
	destRoot string,
	env map[string]string,
) (map[string]string, error) {
	if len(mountFiles) == 0 || destRoot == "" {
		return nil, nil
	}
	if err := os.MkdirAll(destRoot, 0o700); err != nil {
		return nil, fmt.Errorf("create mount cache dir: %w", err)
	}
	materialized := make(map[string]string, len(mountFiles))
	dirMap := make(map[string]string)

	for _, remotePath := range mountFiles {
		data, mode, err := cl.ReadFile(ctx, remotePath)
		if err != nil {
			// Skip files denied by policy or unreadable rather than failing the whole dev session.
			continue
		}
		rel := strings.TrimPrefix(filepath.Clean(remotePath), string(filepath.Separator))
		localPath := filepath.Join(destRoot, rel)
		if err := os.MkdirAll(filepath.Dir(localPath), 0o700); err != nil {
			return materialized, err
		}
		perm := mode & 0o600
		if perm == 0 {
			perm = 0o600
		}
		if err := os.WriteFile(localPath, data, perm); err != nil {
			return materialized, err
		}
		materialized[remotePath] = localPath
		dirMap[filepath.Dir(remotePath)] = filepath.Dir(localPath)
	}

	if env != nil && len(materialized) > 0 {
		for k, v := range env {
			if localPath, ok := materialized[v]; ok {
				env[k] = localPath
			} else if localDir, ok := dirMap[v]; ok {
				env[k] = localDir
			}
		}
	}
	return materialized, nil
}
