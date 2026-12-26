package tunnel

import (
	"bufio"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
)

// ServerConfig configures the in-cluster klados-tunnel server (stub pod or sync sidecar).
type ServerConfig struct {
	// Mode is "tunnel" (default) or "sync".
	Mode string

	// Service is the logical target service name used in diagnostics and 503 messages.
	Service string

	// ControlAddr is the loopback-only TCP listen address for K8s port-forward control connections.
	// Defaults to "127.0.0.1:49152".
	ControlAddr string

	// ProbeAddr is the HTTP listen address for /healthz and /readyz kubelet probes.
	// Defaults to ":49153". Set "-" to disable the probe server (useful in tests).
	ProbeAddr string

	// Token is the required shared secret verified in constant time during handshake.
	Token string

	// Ports lists the app ports bound for reverse ingress forwarding in "tunnel" mode.
	Ports []int32

	// SyncDir is the writable workspace directory in "sync" mode.
	SyncDir string

	// AllowedMountPaths lists container mount directories permitted for ControlOpReadFile.
	AllowedMountPaths []string

	// BlockFileExport denies all ControlOpReadFile requests when true.
	BlockFileExport bool

	// RedactEnvPatterns lists glob patterns of env var keys to exclude from ControlOpGetEnv.
	RedactEnvPatterns []string

	// EnvSource optionally overrides os.Environ for testing.
	EnvSource func() []string

	// Dialer optionally overrides outbound in-cluster TCP dialing for testing.
	Dialer func(ctx context.Context, network, addr string) (net.Conn, error)

	// Logger optionally receives operational log lines.
	Logger func(format string, args ...any)
}

// Server runs inside the klados-tunnel container, accepting authenticated yamux control sessions
// from klados dev and bridging ingress/egress TCP streams and file-sync operations.
type Server struct {
	cfg ServerConfig

	mu             sync.RWMutex
	activeSession  *yamux.Session
	controlLn      net.Listener
	probeServer    *http.Server
	ingressLns     []net.Listener
	ingressAddrs   map[int32]string
	boundControl   string
	boundProbeAddr string
	closed         bool
}

// NewServer constructs a validated klados-tunnel Server.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Mode == "" {
		cfg.Mode = "tunnel"
	}
	if cfg.Mode != "tunnel" && cfg.Mode != "sync" {
		return nil, fmt.Errorf("invalid tunnel mode %q (expected tunnel or sync)", cfg.Mode)
	}
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("tunnel auth token is required")
	}
	if cfg.ControlAddr == "" {
		cfg.ControlAddr = fmt.Sprintf("127.0.0.1:%d", DefaultControlPort)
	}
	if cfg.ProbeAddr == "" {
		cfg.ProbeAddr = fmt.Sprintf(":%d", DefaultProbePort)
	}
	if cfg.Mode == "sync" && strings.TrimSpace(cfg.SyncDir) == "" {
		return nil, errors.New("sync directory is required in sync mode")
	}
	if cfg.EnvSource == nil {
		cfg.EnvSource = os.Environ
	}
	if cfg.Dialer == nil {
		d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		cfg.Dialer = d.DialContext
	}
	if cfg.Logger == nil {
		cfg.Logger = func(string, ...any) {}
	}
	return &Server{
		cfg:          cfg,
		ingressAddrs: make(map[int32]string),
	}, nil
}

// ControlAddress returns the actual bound control address (useful when ControlAddr uses port 0 in tests).
func (s *Server) ControlAddress() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.boundControl
}

// IngressAddress returns the bound listen address for a configured target port.
func (s *Server) IngressAddress(port int32) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ingressAddrs[port]
}

// IsAttached reports whether a klados dev client currently holds an active yamux session.
func (s *Server) IsAttached() bool {
	s.mu.RLock()
	sess := s.activeSession
	s.mu.RUnlock()
	return sess != nil && !sess.IsClosed()
}

// Start binds all listeners and serves until ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {
	if err := s.Listen(); err != nil {
		return err
	}
	return s.Serve(ctx)
}

// Listen binds the control, probe, and (in tunnel mode) ingress listeners without blocking.
func (s *Server) Listen() error {
	ctrlLn, err := net.Listen("tcp", s.cfg.ControlAddr)
	if err != nil {
		return fmt.Errorf("listen control %s: %w", s.cfg.ControlAddr, err)
	}
	s.mu.Lock()
	s.controlLn = ctrlLn
	s.boundControl = ctrlLn.Addr().String()
	s.mu.Unlock()

	if s.cfg.ProbeAddr != "-" {
		probeLn, err := net.Listen("tcp", s.cfg.ProbeAddr)
		if err != nil {
			_ = s.Close()
			return fmt.Errorf("listen probe %s: %w", s.cfg.ProbeAddr, err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		})
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		})
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		s.mu.Lock()
		s.probeServer = srv
		s.boundProbeAddr = probeLn.Addr().String()
		s.mu.Unlock()
		go func() {
			_ = srv.Serve(probeLn)
		}()
	}

	if s.cfg.Mode == "tunnel" {
		seen := map[int32]struct{}{}
		for _, port := range s.cfg.Ports {
			if port <= 0 {
				continue
			}
			if _, ok := seen[port]; ok {
				continue
			}
			seen[port] = struct{}{}
			ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
			if err != nil {
				_ = s.Close()
				return fmt.Errorf("listen ingress port %d: %w", port, err)
			}
			s.mu.Lock()
			s.ingressLns = append(s.ingressLns, ln)
			s.ingressAddrs[port] = ln.Addr().String()
			s.mu.Unlock()
		}
	}

	return nil
}

// ListenIngressOnAddr binds an explicit ingress listener address for a logical target port (for unit tests using port 0).
func (s *Server) ListenIngressOnAddr(targetPort int32, listenAddr string) (string, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	s.ingressLns = append(s.ingressLns, ln)
	s.ingressAddrs[targetPort] = ln.Addr().String()
	s.mu.Unlock()
	return ln.Addr().String(), nil
}

// Serve runs the accept loops until ctx is cancelled or Close is called.
func (s *Server) Serve(ctx context.Context) error {
	var wg sync.WaitGroup

	// Start ingress accept loops for each bound port.
	s.mu.RLock()
	ctrlLn := s.controlLn
	lns := append([]net.Listener(nil), s.ingressLns...)
	addrToPort := make(map[string]int32, len(s.ingressAddrs))
	for port, addr := range s.ingressAddrs {
		addrToPort[addr] = port
	}
	s.mu.RUnlock()

	if ctrlLn == nil {
		return errors.New("server not listening; call Listen first")
	}

	for _, ln := range lns {
		port := addrToPort[ln.Addr().String()]
		wg.Add(1)
		go func(l net.Listener, targetPort int32) {
			defer wg.Done()
			s.acceptIngressLoop(ctx, l, targetPort)
		}(ln, port)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		s.acceptControlLoop(ctx, ctrlLn)
	}()

	<-ctx.Done()
	_ = s.Close()
	wg.Wait()
	return nil
}

// Close stops all listeners, active sessions, and the probe server.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	ctrlLn := s.controlLn
	probeSrv := s.probeServer
	lns := s.ingressLns
	sess := s.activeSession
	s.activeSession = nil
	s.mu.Unlock()

	if sess != nil {
		_ = sess.Close()
	}
	if ctrlLn != nil {
		_ = ctrlLn.Close()
	}
	for _, ln := range lns {
		_ = ln.Close()
	}
	if probeSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = probeSrv.Shutdown(shutCtx)
	}
	return nil
}

func (s *Server) acceptControlLoop(ctx context.Context, ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		go s.handleControlConn(ctx, conn)
	}
}

func (s *Server) handleControlConn(ctx context.Context, conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	var req HandshakeRequest
	if err := readJSONFrame(conn, &req, MaxControlFrameBytes); err != nil {
		_ = conn.Close()
		return
	}
	if req.Version != ProtocolVersion {
		_ = writeJSONFrame(conn, HandshakeResponse{
			OK:    false,
			Error: fmt.Sprintf("unsupported protocol version %d (server expects %d)", req.Version, ProtocolVersion),
		}, MaxControlFrameBytes)
		_ = conn.Close()
		return
	}
	if subtle.ConstantTimeCompare([]byte(req.Token), []byte(s.cfg.Token)) != 1 {
		_ = writeJSONFrame(conn, HandshakeResponse{
			OK:    false,
			Error: "unauthorized: invalid tunnel token",
		}, MaxControlFrameBytes)
		_ = conn.Close()
		return
	}

	s.mu.RLock()
	ports := make([]int32, 0, len(s.ingressAddrs))
	for p := range s.ingressAddrs {
		ports = append(ports, p)
	}
	s.mu.RUnlock()
	sort.Slice(ports, func(i, j int) bool { return ports[i] < ports[j] })

	if err := writeJSONFrame(conn, HandshakeResponse{
		OK:      true,
		Mode:    s.cfg.Mode,
		Service: s.cfg.Service,
		Ports:   ports,
	}, MaxControlFrameBytes); err != nil {
		_ = conn.Close()
		return
	}
	_ = conn.SetDeadline(time.Time{})

	ycfg := yamux.DefaultConfig()
	ycfg.EnableKeepAlive = true
	ycfg.KeepAliveInterval = 15 * time.Second
	ycfg.ConnectionWriteTimeout = 15 * time.Second
	ycfg.LogOutput = io.Discard

	sess, err := yamux.Server(conn, ycfg)
	if err != nil {
		_ = conn.Close()
		return
	}

	// Replace any previous active session cleanly so rapid reconnects succeed immediately.
	s.mu.Lock()
	prev := s.activeSession
	s.activeSession = sess
	s.mu.Unlock()
	if prev != nil {
		_ = prev.Close()
	}

	s.cfg.Logger("tunnel client connected (service=%s mode=%s client=%s)", s.cfg.Service, s.cfg.Mode, req.ClientID)
	defer func() {
		s.mu.Lock()
		if s.activeSession == sess {
			s.activeSession = nil
		}
		s.mu.Unlock()
		_ = sess.Close()
		s.cfg.Logger("tunnel client disconnected (service=%s client=%s)", s.cfg.Service, req.ClientID)
	}()

	for {
		stream, err := sess.AcceptStream()
		if err != nil {
			return
		}
		go s.handleClientStream(ctx, stream)
	}
}

func (s *Server) handleClientStream(ctx context.Context, stream *yamux.Stream) {
	var typ [1]byte
	if _, err := io.ReadFull(stream, typ[:]); err != nil {
		_ = stream.Close()
		return
	}
	switch typ[0] {
	case StreamTypeControl:
		s.handleControlStream(stream)
	case StreamTypeEgressDial:
		s.handleEgressStream(ctx, stream)
	case StreamTypeSyncApply:
		s.handleSyncStream(stream)
	default:
		_ = stream.Close()
	}
}

func (s *Server) handleControlStream(stream *yamux.Stream) {
	defer stream.Close()
	var req ControlRequest
	if err := readJSONFrame(stream, &req, MaxControlFrameBytes); err != nil {
		return
	}
	switch req.Op {
	case ControlOpPing:
		_ = writeJSONFrame(stream, ControlResponse{OK: true}, MaxControlFrameBytes)
	case ControlOpGetEnv:
		envMap := make(map[string]string)
		for _, kv := range s.cfg.EnvSource() {
			k, v, ok := strings.Cut(kv, "=")
			if !ok || k == "" {
				continue
			}
			if isEnvRedacted(k, s.cfg.RedactEnvPatterns) {
				continue
			}
			envMap[k] = v
		}
		var mountFiles []string
		if !s.cfg.BlockFileExport {
			mountFiles = s.discoverMountFiles()
		}
		_ = writeJSONFrame(stream, ControlResponse{
			OK:         true,
			Env:        envMap,
			MountFiles: mountFiles,
		}, MaxControlFrameBytes)
	case ControlOpReadFile:
		if s.cfg.BlockFileExport {
			_ = writeJSONFrame(stream, ControlResponse{
				OK:    false,
				Error: "file export is blocked by policy",
			}, MaxControlFrameBytes)
			return
		}
		safePath, err := validateSafeMountPath(req.Path, s.cfg.AllowedMountPaths)
		if err != nil {
			_ = writeJSONFrame(stream, ControlResponse{
				OK:    false,
				Error: err.Error(),
			}, MaxControlFrameBytes)
			return
		}
		info, err := os.Stat(safePath)
		if err != nil {
			_ = writeJSONFrame(stream, ControlResponse{OK: false, Error: err.Error()}, MaxControlFrameBytes)
			return
		}
		if info.IsDir() {
			_ = writeJSONFrame(stream, ControlResponse{OK: false, Error: "path is a directory"}, MaxControlFrameBytes)
			return
		}
		if info.Size() > int64(MaxControlFrameBytes/2) {
			_ = writeJSONFrame(stream, ControlResponse{OK: false, Error: "file exceeds maximum export size"}, MaxControlFrameBytes)
			return
		}
		data, err := os.ReadFile(safePath)
		if err != nil {
			_ = writeJSONFrame(stream, ControlResponse{OK: false, Error: err.Error()}, MaxControlFrameBytes)
			return
		}
		_ = writeJSONFrame(stream, ControlResponse{
			OK:       true,
			FileData: data,
			FileMode: uint32(info.Mode().Perm()),
		}, MaxControlFrameBytes)
	default:
		_ = writeJSONFrame(stream, ControlResponse{
			OK:    false,
			Error: fmt.Sprintf("unknown control op %q", req.Op),
		}, MaxControlFrameBytes)
	}
}

func (s *Server) discoverMountFiles() []string {
	var files []string
	seen := map[string]struct{}{}
	for _, root := range s.cfg.AllowedMountPaths {
		cleanRoot := filepath.Clean(strings.TrimSpace(root))
		if cleanRoot == "" || !filepath.IsAbs(cleanRoot) || isBlockedSystemPath(cleanRoot) {
			continue
		}
		info, err := os.Stat(cleanRoot)
		if err != nil {
			continue
		}
		if !info.IsDir() {
			if _, err := validateSafeMountPath(cleanRoot, s.cfg.AllowedMountPaths); err == nil {
				if _, dup := seen[cleanRoot]; !dup {
					seen[cleanRoot] = struct{}{}
					files = append(files, cleanRoot)
				}
			}
			continue
		}
		_ = filepath.WalkDir(cleanRoot, func(p string, d os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return nil
			}
			base := filepath.Base(p)
			// Skip Kubernetes atomic ConfigMap/Secret ..timestamp internal directories.
			if strings.HasPrefix(base, "..") {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if d.IsDir() {
				return nil
			}
			if _, err := validateSafeMountPath(p, s.cfg.AllowedMountPaths); err != nil {
				return nil
			}
			if _, dup := seen[p]; !dup {
				seen[p] = struct{}{}
				files = append(files, p)
			}
			return nil
		})
	}
	sort.Strings(files)
	return files
}

func (s *Server) handleEgressStream(ctx context.Context, stream *yamux.Stream) {
	var hdr EgressHeader
	if err := readJSONFrame(stream, &hdr, MaxControlFrameBytes); err != nil {
		_ = stream.Close()
		return
	}
	network := hdr.Network
	if network == "" {
		network = "tcp"
	}
	if network != "tcp" && network != "tcp4" && network != "tcp6" {
		_ = writeJSONFrame(stream, EgressResponse{OK: false, Error: fmt.Sprintf("unsupported network %q", network)}, MaxControlFrameBytes)
		_ = stream.Close()
		return
	}
	if hdr.Address == "" {
		_ = writeJSONFrame(stream, EgressResponse{OK: false, Error: "empty egress address"}, MaxControlFrameBytes)
		_ = stream.Close()
		return
	}

	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	remote, err := s.cfg.Dialer(dialCtx, network, hdr.Address)
	cancel()
	if err != nil {
		_ = writeJSONFrame(stream, EgressResponse{OK: false, Error: err.Error()}, MaxControlFrameBytes)
		_ = stream.Close()
		return
	}
	if err := writeJSONFrame(stream, EgressResponse{OK: true}, MaxControlFrameBytes); err != nil {
		_ = remote.Close()
		_ = stream.Close()
		return
	}
	pipeConns(stream, remote)
}

func (s *Server) handleSyncStream(stream *yamux.Stream) {
	defer stream.Close()
	if s.cfg.Mode != "sync" {
		_ = writeJSONFrame(stream, SyncResult{
			OK:    false,
			Error: "file sync is only enabled when server mode is sync",
		}, MaxControlFrameBytes)
		return
	}
	var batch SyncBatch
	if err := readJSONFrame(stream, &batch, MaxSyncFrameBytes); err != nil {
		_ = writeJSONFrame(stream, SyncResult{OK: false, Error: err.Error()}, MaxControlFrameBytes)
		return
	}

	applied := 0
	for _, op := range batch.Ops {
		target, err := validateSafeSyncPath(s.cfg.SyncDir, op.Path)
		if err != nil {
			_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
			return
		}
		switch op.Op {
		case SyncOpMkdir:
			mode := os.FileMode(op.Mode)
			if mode == 0 {
				mode = 0o755
			}
			if err := os.MkdirAll(target, mode); err != nil {
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
		case SyncOpDelete:
			if err := os.RemoveAll(target); err != nil {
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
		case SyncOpUpsert:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
			mode := os.FileMode(op.Mode)
			if mode == 0 {
				mode = 0o644
			}
			// Atomic temp-file + rename so in-container file watchers never observe half-written files.
			tmp, err := os.CreateTemp(filepath.Dir(target), ".klados-sync-*")
			if err != nil {
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
			tmpPath := tmp.Name()
			if _, err := tmp.Write(op.Data); err != nil {
				_ = tmp.Close()
				_ = os.Remove(tmpPath)
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
			if err := tmp.Chmod(mode); err != nil {
				_ = tmp.Close()
				_ = os.Remove(tmpPath)
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
			if err := tmp.Close(); err != nil {
				_ = os.Remove(tmpPath)
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
			if err := os.Rename(tmpPath, target); err != nil {
				_ = os.Remove(tmpPath)
				_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: err.Error()}, MaxControlFrameBytes)
				return
			}
		default:
			_ = writeJSONFrame(stream, SyncResult{OK: false, Applied: applied, Error: fmt.Sprintf("unknown sync op %q", op.Op)}, MaxControlFrameBytes)
			return
		}
		applied++
	}
	_ = writeJSONFrame(stream, SyncResult{OK: true, Applied: applied}, MaxControlFrameBytes)
}

func (s *Server) acceptIngressLoop(ctx context.Context, ln net.Listener, targetPort int32) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		go s.handleIngressConn(conn, targetPort)
	}
}

func (s *Server) handleIngressConn(conn net.Conn, targetPort int32) {
	s.mu.RLock()
	sess := s.activeSession
	s.mu.RUnlock()

	if sess == nil || sess.IsClosed() {
		s.respondDetached(conn)
		return
	}

	stream, err := sess.OpenStream()
	if err != nil {
		s.respondDetached(conn)
		return
	}
	if _, err := stream.Write([]byte{StreamTypeIngressTCP}); err != nil {
		_ = stream.Close()
		s.respondDetached(conn)
		return
	}
	if err := writeJSONFrame(stream, IngressHeader{TargetPort: targetPort}, MaxControlFrameBytes); err != nil {
		_ = stream.Close()
		s.respondDetached(conn)
		return
	}
	pipeConns(conn, stream)
}

func (s *Server) respondDetached(conn net.Conn) {
	defer conn.Close()
	// Peek briefly to check if the peer is speaking HTTP so browsers/curl get a clear 503 message
	// instead of an abrupt connection reset, while non-HTTP TCP clients close immediately.
	_ = conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	br := bufio.NewReader(conn)
	peek, err := br.Peek(4)
	_ = conn.SetReadDeadline(time.Time{})
	if err == nil && isHTTPPrefix(string(peek)) {
		svc := s.cfg.Service
		if svc == "" {
			svc = "service"
		}
		body := fmt.Sprintf("klados dev tunnel is not connected for %s\n", svc)
		resp := fmt.Sprintf(
			"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
			len(body), body,
		)
		_, _ = io.WriteString(conn, resp)
	}
}

func isHTTPPrefix(p string) bool {
	switch p {
	case "GET ", "POST", "PUT ", "DELE", "PATC", "HEAD", "OPTI", "CONN", "TRAC":
		return true
	default:
		return false
	}
}
