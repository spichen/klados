package redis

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

const (
	LeaseConfigMapName = "preview-op-redis-leases"
	DefaultPort        = int32(6379)
	DefaultMaxDbIndex  = int32(63)
	DefaultEnvVarName  = "REDIS_URL"
	maxConflictRetries = 8
)

// Flusher clears a Redis logical DB index during preview teardown.
type Flusher interface {
	FlushDB(ctx context.Context, addr string, dbIndex int32) error
}

// Allocation represents a leased Redis logical database index.
type Allocation struct {
	DBIndex    int32
	URL        string
	EnvVarName string
}

// Allocator manages Redis logical DB index leases in a Kubernetes ConfigMap
// using optimistic concurrency (resourceVersion) and flushes DBs on release.
type Allocator struct {
	Flusher Flusher
}

// NewAllocator returns an Allocator backed by a direct TCP RESP Flusher.
func NewAllocator() *Allocator {
	return &Allocator{Flusher: &RESPFlusher{Timeout: 5 * time.Second}}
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

// Allocate idempotently acquires a logical DB index in 1..maxDbIndex (0 is reserved for baseline).
func (a *Allocator) Allocate(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Allocation, error) {
	ns := preview.Spec.BaseNamespace
	owner := ownerKey(preview)
	maxIdx := effectiveMaxDbIndex(preview.Spec.Redis)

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
						"app.kubernetes.io/managed-by": "preview-op",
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

		// Idempotency check: if this preview already holds a lease, reuse it.
		if existingIdx, ok := findOwnerLease(cm.Data, owner); ok {
			assigned = existingIdx
			break
		}

		// Pick the lowest free index in 1..maxIdx.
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
	return Allocation{
		DBIndex:    assigned,
		URL:        fmt.Sprintf("redis://%s:%d/%d", host, port, assigned),
		EnvVarName: effectiveEnvVarName(preview.Spec.Redis),
	}, nil
}

// Release flushes the leased Redis DB index and removes its lease from the ConfigMap.
func (a *Allocator) Release(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace
	owner := ownerKey(preview)

	for attempt := 0; attempt < maxConflictRetries; attempt++ {
		cm := &corev1.ConfigMap{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: LeaseConfigMapName}, cm)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}

		idx, ok := findOwnerLease(cm.Data, owner)
		if !ok {
			return nil
		}

		if a.Flusher != nil && preview.Spec.Redis != nil && preview.Spec.Redis.ServiceRef != "" {
			if flushErr := a.Flusher.FlushDB(ctx, buildRedisAddr(preview), idx); flushErr != nil {
				return fmt.Errorf("flush redis DB %d: %w", idx, flushErr)
			}
		}

		delete(cm.Data, strconv.Itoa(int(idx)))
		if updateErr := c.Update(ctx, cm); updateErr != nil {
			if apierrors.IsConflict(updateErr) {
				continue
			}
			return fmt.Errorf("release redis lease from configmap: %w", updateErr)
		}
		return nil
	}

	return fmt.Errorf("failed to release Redis lease after %d retries", maxConflictRetries)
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

// RESPFlusher executes SELECT <dbIndex> and FLUSHDB directly over TCP using the Redis RESP protocol.
type RESPFlusher struct {
	Timeout time.Duration
}

func (f *RESPFlusher) FlushDB(ctx context.Context, addr string, dbIndex int32) error {
	timeout := f.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	dialer := &net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("dial redis %s: %w", addr, err)
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(timeout))
	reader := bufio.NewReader(conn)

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
