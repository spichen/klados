package tunnel

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LocalProxy exposes a single loopback TCP listener speaking both HTTP (forward + CONNECT)
// and SOCKS5 (RFC 1928 no-auth). Cluster-internal hosts are dialed through the tunnel's
// EgressDialFunc (inside the preview pod's network namespace), while public internet hosts
// are dialed directly from the developer's laptop.
type LocalProxy struct {
	dialCluster   EgressDialFunc
	dialDirect    func(ctx context.Context, network, addr string) (net.Conn, error)
	baseNamespace string

	mu     sync.Mutex
	ln     net.Listener
	addr   string
	closed bool
}

// NewLocalProxy constructs a LocalProxy routing cluster-internal destinations through dialCluster.
func NewLocalProxy(dialCluster EgressDialFunc, baseNamespace string) *LocalProxy {
	d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	return &LocalProxy{
		dialCluster:   dialCluster,
		dialDirect:    d.DialContext,
		baseNamespace: baseNamespace,
	}
}

// Start binds on 127.0.0.1:0 (or listenAddr if non-empty) and serves until ctx is cancelled.
func (p *LocalProxy) Start(ctx context.Context, listenAddr string) (string, error) {
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", err
	}
	p.mu.Lock()
	p.ln = ln
	p.addr = ln.Addr().String()
	p.mu.Unlock()

	go func() {
		<-ctx.Done()
		_ = p.Close()
	}()
	go p.acceptLoop(ctx, ln)
	return ln.Addr().String(), nil
}

// Addr returns the bound loopback address.
func (p *LocalProxy) Addr() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.addr
}

// Close stops the proxy listener.
func (p *LocalProxy) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	ln := p.ln
	p.mu.Unlock()
	if ln != nil {
		return ln.Close()
	}
	return nil
}

func (p *LocalProxy) dialTarget(ctx context.Context, addr string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if IsClusterInternalHost(host, p.baseNamespace) {
		return p.dialCluster(ctx, "tcp", addr)
	}
	return p.dialDirect(ctx, "tcp", addr)
}

func (p *LocalProxy) acceptLoop(ctx context.Context, ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		go p.handleConn(ctx, conn)
	}
}

func (p *LocalProxy) handleConn(ctx context.Context, conn net.Conn) {
	br := bufio.NewReader(conn)
	first, err := br.Peek(1)
	if err != nil {
		_ = conn.Close()
		return
	}
	if first[0] == 0x05 {
		p.handleSOCKS5(ctx, conn, br)
		return
	}
	p.handleHTTP(ctx, conn, br)
}

func (p *LocalProxy) handleHTTP(ctx context.Context, conn net.Conn, br *bufio.Reader) {
	req, err := http.ReadRequest(br)
	if err != nil {
		_ = conn.Close()
		return
	}

	if req.Method == http.MethodConnect {
		target := req.Host
		if _, _, splitErr := net.SplitHostPort(target); splitErr != nil {
			target = net.JoinHostPort(target, "443")
		}
		remote, dialErr := p.dialTarget(ctx, target)
		if dialErr != nil {
			_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			_ = conn.Close()
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		pipeConns(&bufferedConn{Conn: conn, r: br}, remote)
		return
	}

	// Plain HTTP proxy request (e.g. GET http://billing.app.svc:8080/health HTTP/1.1).
	target := req.URL.Host
	if target == "" {
		target = req.Host
	}
	if _, _, splitErr := net.SplitHostPort(target); splitErr != nil {
		target = net.JoinHostPort(target, "80")
	}
	remote, dialErr := p.dialTarget(ctx, target)
	if dialErr != nil {
		_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		_ = conn.Close()
		return
	}
	req.RequestURI = ""
	req.URL.Scheme = ""
	req.URL.Host = ""
	req.Header.Del("Proxy-Connection")
	req.Header.Del("Proxy-Authorization")
	if err := req.Write(remote); err != nil {
		_ = remote.Close()
		_ = conn.Close()
		return
	}
	pipeConns(&bufferedConn{Conn: conn, r: br}, remote)
}

func (p *LocalProxy) handleSOCKS5(ctx context.Context, conn net.Conn, br *bufio.Reader) {
	// Greeting: VER(1) NMETHODS(1) METHODS(NMETHODS)
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(br, hdr); err != nil || hdr[0] != 0x05 {
		_ = conn.Close()
		return
	}
	methods := make([]byte, int(hdr[1]))
	if _, err := io.ReadFull(br, methods); err != nil {
		_ = conn.Close()
		return
	}
	// Select NO AUTH (0x00).
	if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
		_ = conn.Close()
		return
	}

	// Request: VER(1) CMD(1) RSV(1) ATYP(1)
	reqHdr := make([]byte, 4)
	if _, err := io.ReadFull(br, reqHdr); err != nil {
		_ = conn.Close()
		return
	}
	if reqHdr[0] != 0x05 || reqHdr[1] != 0x01 { // CONNECT only
		_, _ = conn.Write([]byte{0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		_ = conn.Close()
		return
	}

	var host string
	switch reqHdr[3] {
	case 0x01: // IPv4
		ip := make([]byte, 4)
		if _, err := io.ReadFull(br, ip); err != nil {
			_ = conn.Close()
			return
		}
		host = net.IP(ip).String()
	case 0x03: // Domain name
		lenByte := make([]byte, 1)
		if _, err := io.ReadFull(br, lenByte); err != nil {
			_ = conn.Close()
			return
		}
		dom := make([]byte, int(lenByte[0]))
		if _, err := io.ReadFull(br, dom); err != nil {
			_ = conn.Close()
			return
		}
		host = string(dom)
	case 0x04: // IPv6
		ip := make([]byte, 16)
		if _, err := io.ReadFull(br, ip); err != nil {
			_ = conn.Close()
			return
		}
		host = net.IP(ip).String()
	default:
		_, _ = conn.Write([]byte{0x05, 0x08, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		_ = conn.Close()
		return
	}

	portBytes := make([]byte, 2)
	if _, err := io.ReadFull(br, portBytes); err != nil {
		_ = conn.Close()
		return
	}
	port := binary.BigEndian.Uint16(portBytes)
	target := net.JoinHostPort(host, strconv.Itoa(int(port)))

	remote, dialErr := p.dialTarget(ctx, target)
	if dialErr != nil {
		_, _ = conn.Write([]byte{0x05, 0x04, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		_ = conn.Close()
		return
	}
	if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
		_ = remote.Close()
		_ = conn.Close()
		return
	}
	pipeConns(&bufferedConn{Conn: conn, r: br}, remote)
}

type bufferedConn struct {
	net.Conn
	r io.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) {
	return b.r.Read(p)
}

// ProxyEnvVars returns standard proxy env vars pointing to addr (e.g. "127.0.0.1:54321").
func ProxyEnvVars(addr string) map[string]string {
	proxyURL := fmt.Sprintf("http://%s", addr)
	return map[string]string{
		"HTTP_PROXY":  proxyURL,
		"HTTPS_PROXY": proxyURL,
		"ALL_PROXY":   fmt.Sprintf("socks5h://%s", addr),
		"NO_PROXY":    strings.Join([]string{"localhost", "127.0.0.1", "::1"}, ","),
	}
}
