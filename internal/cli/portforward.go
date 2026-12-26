package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
)

// podPortForwardConn wraps a local TCP connection backed by a client-go PortForwarder,
// tearing down the port-forward goroutine automatically when Close is called.
type podPortForwardConn struct {
	net.Conn
	stopOnce sync.Once
	stopCh   chan struct{}
}

func (c *podPortForwardConn) Close() error {
	err := c.Conn.Close()
	c.stopOnce.Do(func() { close(c.stopCh) })
	return err
}

// dialPodPort establishes a Kubernetes API pods/portforward tunnel (WebSocket with SPDY fallback)
// to podName:remotePort in namespace and returns a standard net.Conn suitable for yamux.
func dialPodPort(ctx context.Context, cfg *rest.Config, namespace, podName string, remotePort int32) (net.Conn, error) {
	if cfg == nil {
		return nil, fmt.Errorf("kubernetes REST config is nil")
	}

	reqURL, err := url.Parse(cfg.Host)
	if err != nil {
		return nil, fmt.Errorf("parse API server URL: %w", err)
	}
	reqURL.Path = strings.TrimRight(reqURL.Path, "/") + fmt.Sprintf("/api/v1/namespaces/%s/pods/%s/portforward", namespace, podName)

	transport, upgrader, err := spdy.RoundTripperFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("build SPDY transport: %w", err)
	}
	spdyDialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, reqURL)

	// Prefer WebSocket tunneling (Kubernetes 1.30+) with automatic fallback to SPDY.
	dialer := spdyDialer
	if wsDialer, wsErr := portforward.NewSPDYOverWebsocketDialer(reqURL, cfg); wsErr == nil {
		dialer = portforward.NewFallbackDialer(wsDialer, spdyDialer, func(err error) bool {
			return err != nil
		})
	}

	stopCh := make(chan struct{})
	readyCh := make(chan struct{})
	errBuf := &bytes.Buffer{}

	pf, err := portforward.NewOnAddresses(
		dialer,
		[]string{"127.0.0.1"},
		[]string{fmt.Sprintf("0:%d", remotePort)},
		stopCh,
		readyCh,
		io.Discard,
		errBuf,
	)
	if err != nil {
		return nil, fmt.Errorf("init port-forward: %w", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- pf.ForwardPorts()
	}()

	select {
	case <-readyCh:
	case pfErr := <-errCh:
		close(stopCh)
		detail := strings.TrimSpace(errBuf.String())
		if detail != "" {
			return nil, fmt.Errorf("port-forward to %s/%s:%d failed: %w (%s)", namespace, podName, remotePort, pfErr, detail)
		}
		return nil, fmt.Errorf("port-forward to %s/%s:%d failed: %w", namespace, podName, remotePort, pfErr)
	case <-ctx.Done():
		close(stopCh)
		return nil, ctx.Err()
	}

	ports, err := pf.GetPorts()
	if err != nil || len(ports) == 0 {
		close(stopCh)
		return nil, fmt.Errorf("port-forward assigned no local port: %w", err)
	}

	localAddr := fmt.Sprintf("127.0.0.1:%d", ports[0].Local)
	d := &net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", localAddr)
	if err != nil {
		close(stopCh)
		return nil, fmt.Errorf("dial local port-forward %s: %w", localAddr, err)
	}
	return &podPortForwardConn{Conn: conn, stopCh: stopCh}, nil
}
