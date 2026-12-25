//go:build integration

package integration

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
	"github.com/spichen/klados/internal/redis"
)

type fakeRESPServer struct {
	addr         string
	ln           net.Listener
	expectedUser string
	expectedPass string

	mu       sync.Mutex
	commands [][]string
}

func startFakeRESPServer(t *testing.T, useTLS bool, expectedUser, expectedPass string) *fakeRESPServer {
	t.Helper()
	var (
		ln  net.Listener
		err error
	)
	if useTLS {
		cert := generateSelfSignedCert(t)
		ln, err = tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		})
	} else {
		ln, err = net.Listen("tcp", "127.0.0.1:0")
	}
	if err != nil {
		t.Fatalf("listen fake RESP server: %v", err)
	}

	s := &fakeRESPServer{
		addr:         ln.Addr().String(),
		ln:           ln,
		expectedUser: expectedUser,
		expectedPass: expectedPass,
	}

	go s.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *fakeRESPServer) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *fakeRESPServer) handleConn(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	authed := s.expectedPass == ""

	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.commands = append(s.commands, args)
		s.mu.Unlock()

		if len(args) == 0 {
			_, _ = conn.Write([]byte("-ERR empty command\r\n"))
			continue
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "AUTH":
			if len(args) == 2 && s.expectedUser == "" && args[1] == s.expectedPass {
				authed = true
				_, _ = conn.Write([]byte("+OK\r\n"))
			} else if len(args) == 3 && args[1] == s.expectedUser && args[2] == s.expectedPass {
				authed = true
				_, _ = conn.Write([]byte("+OK\r\n"))
			} else {
				_, _ = conn.Write([]byte("-WRONGPASS invalid username-password pair\r\n"))
			}
		case "SELECT", "FLUSHDB":
			if !authed {
				_, _ = conn.Write([]byte("-NOAUTH Authentication required\r\n"))
				continue
			}
			_, _ = conn.Write([]byte("+OK\r\n"))
		default:
			_, _ = conn.Write([]byte("-ERR unknown command\r\n"))
		}
	}
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array header, got %q", line)
	}
	n, err := strconv.Atoi(strings.TrimPrefix(line, "*"))
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		lenLine = strings.TrimSpace(lenLine)
		if !strings.HasPrefix(lenLine, "$") {
			return nil, fmt.Errorf("expected bulk length, got %q", lenLine)
		}
		blen, err := strconv.Atoi(strings.TrimPrefix(lenLine, "$"))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, blen+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:blen]))
	}
	return args, nil
}

func generateSelfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ecdsa key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create self-signed cert: %v", err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}
}

func TestIntegration_RedisRESPWireProtocolTCPAndTLS(t *testing.T) {
	ctx := context.Background()
	flusher := &redis.RESPFlusher{Timeout: 3 * time.Second}

	// 1) Plain TCP without auth: SELECT + FLUSHDB
	plainSrv := startFakeRESPServer(t, false, "", "")
	if err := flusher.FlushDB(ctx, plainSrv.addr, 7); err != nil {
		t.Fatalf("plain FlushDB failed: %v", err)
	}
	plainSrv.mu.Lock()
	plainCmds := append([][]string(nil), plainSrv.commands...)
	plainSrv.mu.Unlock()
	if len(plainCmds) != 2 || plainCmds[0][0] != "SELECT" || plainCmds[0][1] != "7" || plainCmds[1][0] != "FLUSHDB" {
		t.Fatalf("unexpected plain RESP commands: %v", plainCmds)
	}

	// 2) Password-only auth over TCP
	passSrv := startFakeRESPServer(t, false, "", "s3cr3t")
	if err := flusher.FlushDBWithOptions(ctx, passSrv.addr, 3, redis.FlushOptions{Password: "s3cr3t"}); err != nil {
		t.Fatalf("password FlushDBWithOptions failed: %v", err)
	}
	if err := flusher.FlushDBWithOptions(ctx, passSrv.addr, 3, redis.FlushOptions{Password: "wrong"}); err == nil || !strings.Contains(err.Error(), "WRONGPASS") {
		t.Fatalf("expected WRONGPASS error, got %v", err)
	}

	// 3) ACL username + password over TLS (self-signed cert with TLSInsecureSkipVerify)
	tlsSrv := startFakeRESPServer(t, true, "klados-acl", "tls-pass-99")
	err := flusher.FlushDBWithOptions(ctx, tlsSrv.addr, 11, redis.FlushOptions{
		Username:              "klados-acl",
		Password:              "tls-pass-99",
		TLS:                   true,
		TLSInsecureSkipVerify: true,
	})
	if err != nil {
		t.Fatalf("TLS ACL FlushDBWithOptions failed: %v", err)
	}
	tlsSrv.mu.Lock()
	tlsCmds := append([][]string(nil), tlsSrv.commands...)
	tlsSrv.mu.Unlock()
	if len(tlsCmds) != 3 || tlsCmds[0][0] != "AUTH" || tlsCmds[0][1] != "klados-acl" || tlsCmds[0][2] != "tls-pass-99" || tlsCmds[1][1] != "11" || tlsCmds[2][0] != "FLUSHDB" {
		t.Fatalf("unexpected TLS ACL RESP commands: %v", tlsCmds)
	}
}

func TestIntegration_RedisConcurrentLeaseAllocationAndEphemeral(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "redis-int")

	// Start a real TCP RESP server and point the Allocator's Flusher to it via port/host override isn't needed
	// when testing Allocate concurrency + ReleaseWithWarning against real envtest Leases.
	alloc := redis.NewAllocator()
	alloc.TeardownTimeout = 500 * time.Millisecond

	enabled := true
	const workers = 6
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		assigned = map[int32]string{}
		errs     []error
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := &previewv1alpha1.PreviewEnvironment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("conc-pr-%d", idx),
					Namespace: ns,
				},
				Spec: previewv1alpha1.PreviewEnvironmentSpec{
					BaseNamespace: ns,
					TargetService: "api",
					Image:         "ghcr.io/org/api:pr",
					Redis: &previewv1alpha1.RedisSpec{
						Enabled:    &enabled,
						Mode:       previewv1alpha1.RedisModeLogicalDB,
						ServiceRef: "shared-redis",
						MaxDbIndex: 15,
					},
				},
			}
			res, err := alloc.Allocate(ctx, k8sClient, p)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			if prev, dup := assigned[res.DBIndex]; dup {
				errs = append(errs, fmt.Errorf("duplicate DB index %d assigned to %s and %s", res.DBIndex, prev, p.Name))
				return
			}
			assigned[res.DBIndex] = p.Name
		}(i)
	}
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("concurrent lease allocation errors: %v", errs)
	}
	if len(assigned) != workers {
		t.Fatalf("expected %d unique DB indices, got %d (%v)", workers, len(assigned), assigned)
	}

	// Test EphemeralProvisioner constructor + full Provision & Teardown on real envtest API server.
	eph := redis.NewEphemeralProvisioner()
	eph.Scheme = testScheme
	eph.PodDefaults = &poddefaults.Config{
		RedisImage:       "redis:7.4-alpine",
		ImagePullSecrets: poddefaults.ParsePullSecrets("my-reg"),
	}
	ephPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "eph-redis-pr",
			Namespace: ns,
			UID:       types.UID("33333333-3333-3333-3333-333333333333"),
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr",
			Redis: &previewv1alpha1.RedisSpec{
				Enabled: &enabled,
				Mode:    previewv1alpha1.RedisModeEphemeral,
			},
		},
	}
	res, err := eph.Provision(ctx, k8sClient, ephPreview)
	if err != nil {
		t.Fatalf("ephemeral Redis Provision: %v", err)
	}
	if res.Ready {
		t.Fatalf("expected ephemeral Redis Ready=false until Deployment reports ReadyReplicas")
	}
	markDeploymentReady(t, ns, "redis-prev-eph-redis-pr", 1)
	res, err = eph.Provision(ctx, k8sClient, ephPreview)
	if err != nil || !res.Ready {
		t.Fatalf("ephemeral Redis Provision after Ready: ready=%v err=%v", res.Ready, err)
	}
	if err := eph.Teardown(ctx, k8sClient, ephPreview); err != nil {
		t.Fatalf("ephemeral Redis Teardown: %v", err)
	}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "redis-prev-eph-redis-pr"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral Redis Deployment deleted, err=%v", err)
	}
	_ = corev1.Secret{}
}
