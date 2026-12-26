package tunnel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
)

// ClientConfig configures a local klados dev tunnel client connecting to a klados-tunnel pod.
type ClientConfig struct {
	Token    string
	ClientID string

	// LocalHost is the loopback host to forward incoming cluster traffic to (default "127.0.0.1").
	LocalHost string

	// PortMap maps remote pod target ports to local ports on LocalHost (e.g. 8080 -> 3000).
	// If a remote port is not in PortMap, it defaults to forwarding to the same port number locally.
	PortMap map[int32]int32

	// ReloadGrace is how long the client retries dialing LocalHost:localPort on connection refused
	// before giving up, preventing transient 502s while local file watchers restart the app.
	// Defaults to 3s.
	ReloadGrace time.Duration

	// Logger optionally logs tunnel lifecycle events.
	Logger func(format string, args ...any)
}

// Client manages one authenticated yamux session to a klados-tunnel Server.
type Client struct {
	cfg     ClientConfig
	session *yamux.Session
	info    HandshakeResponse

	doneOnce sync.Once
	doneCh   chan struct{}
}

// Connect performs the authenticated handshake over rawConn and starts accepting reverse ingress streams.
func Connect(ctx context.Context, rawConn net.Conn, cfg ClientConfig) (*Client, error) {
	if cfg.LocalHost == "" {
		cfg.LocalHost = "127.0.0.1"
	}
	if cfg.ReloadGrace == 0 {
		cfg.ReloadGrace = 3 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = func(string, ...any) {}
	}

	if dl, ok := ctx.Deadline(); ok {
		_ = rawConn.SetDeadline(dl)
	} else {
		_ = rawConn.SetDeadline(time.Now().Add(10 * time.Second))
	}

	if err := writeJSONFrame(rawConn, HandshakeRequest{
		Version:  ProtocolVersion,
		Token:    cfg.Token,
		ClientID: cfg.ClientID,
	}, MaxControlFrameBytes); err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("send tunnel handshake: %w", err)
	}

	var resp HandshakeResponse
	if err := readJSONFrame(rawConn, &resp, MaxControlFrameBytes); err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("read tunnel handshake: %w", err)
	}
	if !resp.OK {
		_ = rawConn.Close()
		return nil, fmt.Errorf("tunnel handshake rejected: %s", resp.Error)
	}
	_ = rawConn.SetDeadline(time.Time{})

	ycfg := yamux.DefaultConfig()
	ycfg.EnableKeepAlive = true
	ycfg.KeepAliveInterval = 15 * time.Second
	ycfg.ConnectionWriteTimeout = 15 * time.Second
	ycfg.LogOutput = io.Discard

	sess, err := yamux.Client(rawConn, ycfg)
	if err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("start yamux client: %w", err)
	}

	c := &Client{
		cfg:     cfg,
		session: sess,
		info:    resp,
		doneCh:  make(chan struct{}),
	}
	go c.acceptIngressLoop()
	return c, nil
}

// Info returns the server metadata from the handshake.
func (c *Client) Info() HandshakeResponse {
	return c.info
}

// Done is closed when the underlying yamux session terminates.
func (c *Client) Done() <-chan struct{} {
	return c.doneCh
}

// IsClosed reports whether the tunnel session has ended.
func (c *Client) IsClosed() bool {
	return c.session == nil || c.session.IsClosed()
}

// Close closes the yamux session.
func (c *Client) Close() error {
	c.doneOnce.Do(func() { close(c.doneCh) })
	if c.session != nil {
		return c.session.Close()
	}
	return nil
}

func (c *Client) acceptIngressLoop() {
	defer c.doneOnce.Do(func() { close(c.doneCh) })
	for {
		stream, err := c.session.AcceptStream()
		if err != nil {
			return
		}
		go c.handleServerStream(stream)
	}
}

func (c *Client) handleServerStream(stream *yamux.Stream) {
	var typ [1]byte
	if _, err := io.ReadFull(stream, typ[:]); err != nil {
		_ = stream.Close()
		return
	}
	if typ[0] != StreamTypeIngressTCP {
		_ = stream.Close()
		return
	}
	var hdr IngressHeader
	if err := readJSONFrame(stream, &hdr, MaxControlFrameBytes); err != nil {
		_ = stream.Close()
		return
	}

	localPort := hdr.TargetPort
	if mapped, ok := c.cfg.PortMap[hdr.TargetPort]; ok && mapped > 0 {
		localPort = mapped
	}
	localAddr := fmt.Sprintf("%s:%d", c.cfg.LocalHost, localPort)

	localConn, err := dialWithReloadGrace(localAddr, c.cfg.ReloadGrace)
	if err != nil {
		c.cfg.Logger("ingress %d -> %s failed: %v", hdr.TargetPort, localAddr, err)
		_ = stream.Close()
		return
	}
	pipeConns(stream, localConn)
}

func dialWithReloadGrace(addr string, grace time.Duration) (net.Conn, error) {
	deadline := time.Now().Add(grace)
	backoff := 50 * time.Millisecond
	for {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err == nil {
			return conn, nil
		}
		if grace <= 0 || time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(backoff)
		if backoff < 250*time.Millisecond {
			backoff *= 2
		}
	}
}

func (c *Client) controlRPC(ctx context.Context, req ControlRequest) (ControlResponse, error) {
	stream, err := c.session.OpenStream()
	if err != nil {
		return ControlResponse{}, err
	}
	defer stream.Close()

	if dl, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(dl)
	}
	if _, err := stream.Write([]byte{StreamTypeControl}); err != nil {
		return ControlResponse{}, err
	}
	if err := writeJSONFrame(stream, req, MaxControlFrameBytes); err != nil {
		return ControlResponse{}, err
	}
	var resp ControlResponse
	if err := readJSONFrame(stream, &resp, MaxControlFrameBytes); err != nil {
		return ControlResponse{}, err
	}
	if !resp.OK {
		return resp, errors.New(resp.Error)
	}
	return resp, nil
}

// Ping verifies the tunnel control channel is healthy.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.controlRPC(ctx, ControlRequest{Op: ControlOpPing})
	return err
}

// GetEnv fetches the pod's resolved environment variables and list of exportable mounted files.
func (c *Client) GetEnv(ctx context.Context) (map[string]string, []string, error) {
	resp, err := c.controlRPC(ctx, ControlRequest{Op: ControlOpGetEnv})
	if err != nil {
		return nil, nil, err
	}
	return resp.Env, resp.MountFiles, nil
}

// ReadFile fetches a mounted config file from the pod.
func (c *Client) ReadFile(ctx context.Context, path string) ([]byte, os.FileMode, error) {
	resp, err := c.controlRPC(ctx, ControlRequest{Op: ControlOpReadFile, Path: path})
	if err != nil {
		return nil, 0, err
	}
	return resp.FileData, os.FileMode(resp.FileMode), nil
}

// DialEgress opens a TCP connection to an in-cluster host:port dialed from inside the tunnel pod.
func (c *Client) DialEgress(ctx context.Context, network, address string) (net.Conn, error) {
	if network == "" {
		network = "tcp"
	}
	stream, err := c.session.OpenStream()
	if err != nil {
		return nil, err
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(dl)
	}
	if _, err := stream.Write([]byte{StreamTypeEgressDial}); err != nil {
		_ = stream.Close()
		return nil, err
	}
	if err := writeJSONFrame(stream, EgressHeader{Network: network, Address: address}, MaxControlFrameBytes); err != nil {
		_ = stream.Close()
		return nil, err
	}
	var resp EgressResponse
	if err := readJSONFrame(stream, &resp, MaxControlFrameBytes); err != nil {
		_ = stream.Close()
		return nil, err
	}
	if !resp.OK {
		_ = stream.Close()
		return nil, fmt.Errorf("remote dial %s: %s", address, resp.Error)
	}
	_ = stream.SetDeadline(time.Time{})
	return stream, nil
}

// ApplySyncBatch sends a batch of file mutations to a sync-mode klados-tunnel sidecar.
func (c *Client) ApplySyncBatch(ctx context.Context, ops []SyncOp) (int, error) {
	if len(ops) == 0 {
		return 0, nil
	}
	stream, err := c.session.OpenStream()
	if err != nil {
		return 0, err
	}
	defer stream.Close()

	if dl, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(dl)
	}
	if _, err := stream.Write([]byte{StreamTypeSyncApply}); err != nil {
		return 0, err
	}
	if err := writeJSONFrame(stream, SyncBatch{Ops: ops}, MaxSyncFrameBytes); err != nil {
		return 0, err
	}
	var res SyncResult
	if err := readJSONFrame(stream, &res, MaxControlFrameBytes); err != nil {
		return 0, err
	}
	if !res.OK {
		return res.Applied, errors.New(res.Error)
	}
	return res.Applied, nil
}

// SessionManager maintains a reconnecting Client so local TCP forwarders keep their bound
// 127.0.0.1:<port> listeners intact across network blips or laptop sleep/wake cycles.
type SessionManager struct {
	dialControl func(ctx context.Context) (net.Conn, error)
	cfg         ClientConfig

	mu     sync.RWMutex
	client *Client
}

// NewSessionManager wraps a control dialer with automatic background reconnection.
func NewSessionManager(dialControl func(ctx context.Context) (net.Conn, error), cfg ClientConfig) *SessionManager {
	if cfg.Logger == nil {
		cfg.Logger = func(string, ...any) {}
	}
	return &SessionManager{
		dialControl: dialControl,
		cfg:         cfg,
	}
}

// ConnectInitial establishes the first tunnel session synchronously.
func (m *SessionManager) ConnectInitial(ctx context.Context) (*Client, error) {
	conn, err := m.dialControl(ctx)
	if err != nil {
		return nil, err
	}
	cl, err := Connect(ctx, conn, m.cfg)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.client = cl
	m.mu.Unlock()
	return cl, nil
}

// MaintainReconnect watches the active session and transparently reconnects whenever it drops.
func (m *SessionManager) MaintainReconnect(ctx context.Context, onReconnect func(*Client)) {
	for {
		m.mu.RLock()
		cl := m.client
		m.mu.RUnlock()

		if cl != nil {
			select {
			case <-ctx.Done():
				_ = cl.Close()
				return
			case <-cl.Done():
			}
		}

		backoff := 500 * time.Millisecond
		for {
			if ctx.Err() != nil {
				return
			}
			m.cfg.Logger("tunnel disconnected; reconnecting...")
			connCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			conn, err := m.dialControl(connCtx)
			var next *Client
			if err == nil {
				next, err = Connect(connCtx, conn, m.cfg)
			}
			cancel()
			if err == nil {
				m.mu.Lock()
				m.client = next
				m.mu.Unlock()
				m.cfg.Logger("tunnel reconnected")
				if onReconnect != nil {
					onReconnect(next)
				}
				break
			}
			m.cfg.Logger("tunnel reconnect failed: %v (retrying in %s)", err, backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 5*time.Second {
				backoff *= 2
			}
		}
	}
}

// Current returns the currently active Client (may be nil during brief reconnect windows).
func (m *SessionManager) Current() *Client {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.client
}

// DialEgress dials through the active session (used by Forwarder and LocalProxy).
func (m *SessionManager) DialEgress(ctx context.Context, network, address string) (net.Conn, error) {
	cl := m.Current()
	if cl == nil || cl.IsClosed() {
		return nil, errors.New("tunnel session is currently reconnecting")
	}
	return cl.DialEgress(ctx, network, address)
}

// Close closes the active session.
func (m *SessionManager) Close() error {
	m.mu.Lock()
	cl := m.client
	m.client = nil
	m.mu.Unlock()
	if cl != nil {
		return cl.Close()
	}
	return nil
}
