package redis

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const (
	LeaseConfigMapName     = "klados-redis-leases"
	DefaultPort            = int32(6379)
	DefaultMaxDbIndex      = int32(63)
	DefaultEnvVarName      = "REDIS_URL"
	DefaultTeardownTimeout = 2 * time.Minute
	maxConflictRetries     = 8
)

// FlushOptions configures authentication and TLS when connecting to a shared Redis instance (D1).
type FlushOptions struct {
	Username              string
	Password              string
	TLS                   bool
	TLSInsecureSkipVerify bool
}

// Flusher clears a Redis logical DB index during preview teardown.
type Flusher interface {
	FlushDB(ctx context.Context, addr string, dbIndex int32) error
}

// AuthFlusher extends Flusher with auth and TLS support (D1).
type AuthFlusher interface {
	FlushDBWithOptions(ctx context.Context, addr string, dbIndex int32, opts FlushOptions) error
}

// Allocation represents a leased Redis logical database index.
type Allocation struct {
	DBIndex    int32
	URL        string
	EnvVarName string
	EnvVars    map[string]string
}

// Allocator manages Redis logical DB index leases in a Kubernetes ConfigMap
// using optimistic concurrency (resourceVersion) and flushes DBs on release.
type Allocator struct {
	Flusher         Flusher
	TeardownTimeout time.Duration
	Now             func() time.Time
}

// NewAllocator returns an Allocator backed by a direct TCP/TLS RESP Flusher.
func NewAllocator() *Allocator {
	return &Allocator{
		Flusher:         &RESPFlusher{Timeout: 5 * time.Second},
		TeardownTimeout: DefaultTeardownTimeout,
	}
}

func (a *Allocator) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now().UTC()
}

func (a *Allocator) teardownTimeout() time.Duration {
	if a.TeardownTimeout > 0 {
		return a.TeardownTimeout
	}
	return DefaultTeardownTimeout
}

func ownerKey(preview *previewv1alpha1.PreviewEnvironment) string {
	return preview.Namespace + "/" + preview.Name
}

func effectivePort(spec *previewv1alpha1.RedisSpec) int32 {
	if spec != nil && spec.Port > 0 {
		return spec.Port
	}
	return DefaultPort
}

func effectiveMaxDbIndex(spec *previewv1alpha1.RedisSpec) int32 {
	if spec != nil && spec.MaxDbIndex > 0 {
		return spec.MaxDbIndex
	}
	return DefaultMaxDbIndex
}

func effectiveEnvVarName(spec *previewv1alpha1.RedisSpec) string {
	if spec != nil && spec.EnvVarName != "" {
		return spec.EnvVarName
	}
	return DefaultEnvVarName
}

// buildRedisEnvVars populates the primary Redis env var plus any additional EnvVarNames (D4).
func buildRedisEnvVars(spec *previewv1alpha1.RedisSpec, redisURL string) map[string]string {
	primary := effectiveEnvVarName(spec)
	envs := map[string]string{
		primary: redisURL,
	}
	if spec != nil {
		for _, extra := range spec.EnvVarNames {
			if extra != "" {
				envs[extra] = redisURL
			}
		}
	}
	return envs
}

func buildRedisHost(preview *previewv1alpha1.PreviewEnvironment) string {
	svc := preview.Spec.Redis.ServiceRef
	if preview.Namespace == preview.Spec.BaseNamespace {
		return svc
	}
	return fmt.Sprintf("%s.%s.svc", svc, preview.Spec.BaseNamespace)
}

func buildRedisAddr(preview *previewv1alpha1.PreviewEnvironment) string {
	host := fmt.Sprintf("%s.%s.svc", preview.Spec.Redis.ServiceRef, preview.Spec.BaseNamespace)
	return fmt.Sprintf("%s:%d", host, effectivePort(preview.Spec.Redis))
}

func resolveSharedRedisAuth(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (username, password string, err error) {
	spec := preview.Spec.Redis
	if spec == nil || spec.AuthSecretRef == nil || spec.AuthSecretRef.Name == "" {
		return "", "", nil
	}
	sec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: preview.Spec.BaseNamespace, Name: spec.AuthSecretRef.Name}, sec); err != nil {
		return "", "", fmt.Errorf("get redis auth secret %s/%s: %w", preview.Spec.BaseNamespace, spec.AuthSecretRef.Name, err)
	}
	passKey := spec.PasswordKey
	if passKey == "" {
		passKey = "password"
	}
	password = string(sec.Data[passKey])
	if password == "" {
		password = sec.StringData[passKey]
	}
	if spec.UsernameKey != "" {
		username = string(sec.Data[spec.UsernameKey])
		if username == "" {
			username = sec.StringData[spec.UsernameKey]
		}
	}
	return username, password, nil
}

func buildRedisURL(scheme, username, password, host string, port int32, dbIndex int32) string {
	u := &url.URL{
		Scheme: scheme,
		Host:   fmt.Sprintf("%s:%d", host, port),
		Path:   fmt.Sprintf("/%d", dbIndex),
	}
	if password != "" {
		if username != "" {
			u.User = url.UserPassword(username, password)
		} else {
			u.User = url.UserPassword("", password)
		}
	} else if username != "" {
		u.User = url.User(username)
	}
	return u.String()
}

// Allocate idempotently acquires a logical DB index in 1..maxDbIndex (0 is reserved for baseline).
func (a *Allocator) Allocate(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Allocation, error) {
	ns := preview.Spec.BaseNamespace
	owner := ownerKey(preview)
	maxIdx := effectiveMaxDbIndex(preview.Spec.Redis)

	username, password, err := resolveSharedRedisAuth(ctx, c, preview)
	if err != nil {
		return Allocation{}, err
	}

	var assigned int32
	for attempt := 0; attempt < maxConflictRetries; attempt++ {
		cm := &corev1.ConfigMap{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: LeaseConfigMapName}, cm)
		if apierrors.IsNotFound(err) {
			assigned = 1
			newCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      LeaseConfigMapName,
					Namespace: ns,
					Labels: map[string]string{
						"app.kubernetes.io/managed-by": "klados",
					},
				},
				Data: map[string]string{
					strconv.Itoa(int(assigned)): owner,
				},
			}
			if createErr := c.Create(ctx, newCM); createErr != nil {
				if apierrors.IsAlreadyExists(createErr) || apierrors.IsConflict(createErr) {
					continue
				}
				return Allocation{}, fmt.Errorf("create redis lease configmap: %w", createErr)
			}
			break
		} else if err != nil {
			return Allocation{}, err
		}

		if cm.Data == nil {
			cm.Data = map[string]string{}
		}

		if existingIdx, ok := findOwnerLease(cm.Data, owner); ok {
			assigned = existingIdx
			break
		}

		found := int32(-1)
		for idx := int32(1); idx <= maxIdx; idx++ {
			if _, taken := cm.Data[strconv.Itoa(int(idx))]; !taken {
				found = idx
				break
			}
		}
		if found < 0 {
			return Allocation{}, fmt.Errorf("no free Redis logical DB index available in range 1..%d", maxIdx)
		}

		cm.Data[strconv.Itoa(int(found))] = owner
		if updateErr := c.Update(ctx, cm); updateErr != nil {
			if apierrors.IsConflict(updateErr) {
				continue
			}
			return Allocation{}, fmt.Errorf("update redis lease configmap: %w", updateErr)
		}
		assigned = found
		break
	}

	if assigned == 0 {
		return Allocation{}, fmt.Errorf("failed to acquire Redis lease after %d optimistic-locking retries", maxConflictRetries)
	}

	port := effectivePort(preview.Spec.Redis)
	host := buildRedisHost(preview)
	scheme := "redis"
	if preview.Spec.Redis != nil && preview.Spec.Redis.TLS {
		scheme = "rediss"
	}
	redisURL := buildRedisURL(scheme, username, password, host, port, assigned)
	return Allocation{
		DBIndex:    assigned,
		URL:        redisURL,
		EnvVarName: effectiveEnvVarName(preview.Spec.Redis),
		EnvVars:    buildRedisEnvVars(preview.Spec.Redis, redisURL),
	}, nil
}

// Release flushes the leased Redis DB index and removes its lease from the ConfigMap.
func (a *Allocator) Release(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	_, err := a.ReleaseWithWarning(ctx, c, preview)
	return err
}

// ReleaseWithWarning attempts to flush the leased Redis DB index and remove its lease.
// If the shared Redis instance remains unreachable past TeardownTimeout after DeletionTimestamp,
// it releases the lease anyway and returns a non-empty warning describing the unflushed DB (D3).
func (a *Allocator) ReleaseWithWarning(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (warning string, err error) {
	ns := preview.Spec.BaseNamespace
	owner := ownerKey(preview)

	for attempt := 0; attempt < maxConflictRetries; attempt++ {
		cm := &corev1.ConfigMap{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: LeaseConfigMapName}, cm)
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		if err != nil {
			return "", err
		}

		idx, ok := findOwnerLease(cm.Data, owner)
		if !ok {
			return "", nil
		}

		if a.Flusher != nil && preview.Spec.Redis != nil && preview.Spec.Redis.ServiceRef != "" {
			username, password, authErr := resolveSharedRedisAuth(ctx, c, preview)
			var flushErr error
			if authErr != nil {
				flushErr = authErr
			} else if af, ok := a.Flusher.(AuthFlusher); ok {
				flushErr = af.FlushDBWithOptions(ctx, buildRedisAddr(preview), idx, FlushOptions{
					Username:              username,
					Password:              password,
					TLS:                   preview.Spec.Redis.TLS,
					TLSInsecureSkipVerify: preview.Spec.Redis.TLSInsecureSkipVerify,
				})
			} else {
				flushErr = a.Flusher.FlushDB(ctx, buildRedisAddr(preview), idx)
			}

			if flushErr != nil {
				// Avoid wedging PreviewEnvironment in Terminating forever if shared Redis is unreachable (D3).
				if !preview.DeletionTimestamp.IsZero() && a.now().Sub(preview.DeletionTimestamp.Time) >= a.teardownTimeout() {
					warning = fmt.Sprintf("gave up flushing unreachable shared Redis DB %d after %s (%v); lease released and DB %d may still contain stale keys",
						idx, a.teardownTimeout(), flushErr, idx)
				} else {
					return "", fmt.Errorf("flush redis DB %d: %w", idx, flushErr)
				}
			}
		}

		delete(cm.Data, strconv.Itoa(int(idx)))
		if updateErr := c.Update(ctx, cm); updateErr != nil {
			if apierrors.IsConflict(updateErr) {
				continue
			}
			return "", fmt.Errorf("release redis lease from configmap: %w", updateErr)
		}
		return warning, nil
	}

	return "", fmt.Errorf("failed to release Redis lease after %d retries", maxConflictRetries)
}

func findOwnerLease(data map[string]string, owner string) (int32, bool) {
	for k, v := range data {
		if v == owner {
			if n, err := strconv.Atoi(k); err == nil && n > 0 {
				return int32(n), true
			}
		}
	}
	return 0, false
}

// RESPFlusher executes optional AUTH, SELECT <dbIndex>, and FLUSHDB directly over TCP/TLS using RESP.
type RESPFlusher struct {
	Timeout time.Duration
}

func (f *RESPFlusher) FlushDB(ctx context.Context, addr string, dbIndex int32) error {
	return f.FlushDBWithOptions(ctx, addr, dbIndex, FlushOptions{})
}

func (f *RESPFlusher) FlushDBWithOptions(ctx context.Context, addr string, dbIndex int32, opts FlushOptions) error {
	timeout := f.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	dialer := &net.Dialer{Timeout: timeout}
	var conn net.Conn
	var err error
	if opts.TLS {
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config: &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: opts.TLSInsecureSkipVerify, //nolint:gosec // explicitly user-configured for self-signed staging certs
			},
		}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return fmt.Errorf("dial redis %s: %w", addr, err)
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(timeout))
	reader := bufio.NewReader(conn)

	if opts.Password != "" {
		if opts.Username != "" {
			if err := sendRESP(conn, reader, "AUTH", opts.Username, opts.Password); err != nil {
				return fmt.Errorf("redis AUTH: %w", err)
			}
		} else {
			if err := sendRESP(conn, reader, "AUTH", opts.Password); err != nil {
				return fmt.Errorf("redis AUTH: %w", err)
			}
		}
	}
	if err := sendRESP(conn, reader, "SELECT", strconv.Itoa(int(dbIndex))); err != nil {
		return fmt.Errorf("redis SELECT %d: %w", dbIndex, err)
	}
	if err := sendRESP(conn, reader, "FLUSHDB"); err != nil {
		return fmt.Errorf("redis FLUSHDB: %w", err)
	}
	return nil
}

func sendRESP(conn net.Conn, reader *bufio.Reader, args ...string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := conn.Write([]byte(b.String())); err != nil {
		return err
	}
	line, err := reader.ReadString('\n')
	if err != nil {
		return err
	}
	line = strings.TrimSpace(line)
	if strings.HasPrefix(line, "-") {
		return fmt.Errorf("redis error: %s", strings.TrimPrefix(line, "-"))
	}
	return nil
}
