// Package substraterouter routes the credential and authorization calls of Agent Substrate's shared
// egress gateway to the preview that owns the calling actor. Those calls carry no routing header:
// only the protobuf message names the actor, and the actor's SPIFFE ID holds its atespace.
package substraterouter

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// actorField locates the caller's SPIFFE ID in a request message.
type actorField struct {
	path []protowire.Number
	kind string
}

// methods lists the only RPCs the router forwards.
var methods = map[string]actorField{
	// FetchSecretRequest.actor_spiffe_id
	"/substrate.credprovider.v1.CredentialProvider/FetchSecret": {path: []protowire.Number{2}, kind: "actor"},
	// CheckRequest.attributes.source.principal
	"/envoy.service.auth.v3.Authorization/Check": {path: []protowire.Number{1, 1, 4}, kind: "worker-for-actor"},
}

// Config configures a Router.
type Config struct {
	// Namespace holds the PreviewEnvironments, the shared backend, and its preview copies.
	Namespace string
	// BackendService is the shared backend's Service, and the targetService previews swap.
	BackendService string
	// BackendPort is the gRPC port of the shared backend and of every preview copy.
	BackendPort int
	// ServiceDomainSuffix is appended to "<service>.<namespace>." when dialing and verifying backend
	// TLS certificates. Defaults to "svc" (set "svc.cluster.local" if serving certs only include the FQDN).
	ServiceDomainSuffix string
	// AtespacePrefix plus the preview name is the preview's atespace. It must not be empty, so that a
	// preview can never take over an atespace of the baseline.
	AtespacePrefix string
	// MaxConnectionAge bounds how long inbound HTTP/2 connections stay open before the server asks
	// the client to reconnect (ensuring rotated CAs take effect on persistent gateway connections).
	// Defaults to 5m when zero; set negative to disable.
	MaxConnectionAge time.Duration
	// Credentials dial the shared backend and the preview copies.
	Credentials credentials.TransportCredentials
}

// Router forwards each call to the backend that serves the calling actor's atespace.
type Router struct {
	reader client.Reader
	cfg    Config
	dialer func(context.Context, string) (net.Conn, error)

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// New returns a Router that finds previews through reader.
func New(reader client.Reader, cfg Config) (*Router, error) {
	switch {
	case cfg.Namespace == "":
		return nil, errors.New("namespace is required")
	case cfg.BackendService == "":
		return nil, errors.New("backend service is required")
	case cfg.BackendPort < 1 || cfg.BackendPort > 65535:
		return nil, fmt.Errorf("invalid backend port %d", cfg.BackendPort)
	case cfg.AtespacePrefix == "":
		return nil, errors.New("atespace prefix is required")
	case cfg.Credentials == nil:
		return nil, errors.New("backend credentials are required")
	}
	cfg.ServiceDomainSuffix = strings.Trim(strings.TrimSpace(cfg.ServiceDomainSuffix), ".")
	if cfg.ServiceDomainSuffix == "" {
		cfg.ServiceDomainSuffix = "svc"
	}
	if cfg.MaxConnectionAge == 0 {
		cfg.MaxConnectionAge = 5 * time.Minute
	}
	dialer := func(ctx context.Context, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	return &Router{reader: reader, cfg: cfg, dialer: dialer, conns: map[string]*grpc.ClientConn{}}, nil
}

// NewServer returns a gRPC server that serves only the calls r routes.
func (r *Router) NewServer(creds credentials.TransportCredentials) *grpc.Server {
	opts := []grpc.ServerOption{
		grpc.Creds(creds),
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(r.handle),
	}
	if r.cfg.MaxConnectionAge > 0 {
		opts = append(opts, grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      r.cfg.MaxConnectionAge,
			MaxConnectionAgeGrace: 30 * time.Second,
		}))
	}
	return grpc.NewServer(opts...)
}

// Evict closes and removes the cached backend connection for service (no-op for the shared backend).
func (r *Router) Evict(service string) {
	if service == "" || service == r.cfg.BackendService {
		return
	}
	r.mu.Lock()
	conn, ok := r.conns[service]
	if ok {
		delete(r.conns, service)
	}
	r.mu.Unlock()
	if ok && conn != nil {
		_ = conn.Close()
	}
}

// EvictPreview closes and removes any cached backend connection created for a deleted preview.
func (r *Router) EvictPreview(preview *previewv1alpha1.PreviewEnvironment) {
	if preview == nil {
		return
	}
	for _, svc := range preview.Status.Services {
		if svc.TargetService == r.cfg.BackendService && svc.WorkloadName != "" {
			r.Evict(svc.WorkloadName)
		}
	}
	if name := preview.WorkloadNameFor(r.cfg.BackendService); name != "" {
		r.Evict(name)
	}
}

// Close closes the backend connections.
func (r *Router) Close() {
	r.mu.Lock()
	conns := r.conns
	r.conns = map[string]*grpc.ClientConn{}
	r.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (r *Router) handle(_ any, stream grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(stream)
	field, ok := methods[method]
	if !ok {
		return status.Errorf(codes.Unimplemented, "klados-substrate-router does not serve %s", method)
	}
	var request, response []byte
	if err := stream.RecvMsg(&request); err != nil {
		return err
	}
	atespace, err := atespaceOf(request, field)
	if err != nil {
		log.Printf("refused %s: %v", method, err)
		return status.Error(codes.PermissionDenied, "the request does not name an actor")
	}
	service, err := r.backendFor(stream.Context(), atespace)
	if err != nil {
		log.Printf("refused %s from atespace %q: %v", method, atespace, err)
		return status.Error(codes.Unavailable, "the actor's preview backend is not available")
	}
	conn, err := r.connTo(service)
	if err != nil {
		log.Printf("connect to %s: %v", service, err)
		return status.Error(codes.Unavailable, "the backend is not available")
	}
	ctx := forwardTraceContext(stream.Context())
	if err := conn.Invoke(ctx, method, &request, &response, grpc.ForceCodec(rawCodec{})); err != nil {
		return err
	}
	return stream.SendMsg(&response)
}

// backendFor returns the Service that serves atespace: the preview's copy when the preview swaps the
// backend, else the shared one. For atespaces under AtespacePrefix, it fails closed (never falling back
// to the shared backend) if the preview is missing, terminating, sleeping, not yet reconciled, or unready.
func (r *Router) backendFor(ctx context.Context, atespace string) (string, error) {
	name, ok := strings.CutPrefix(atespace, r.cfg.AtespacePrefix)
	if !ok {
		return r.cfg.BackendService, nil
	}
	if name == "" {
		return "", fmt.Errorf("atespace %q has an empty preview name", atespace)
	}
	preview := &previewv1alpha1.PreviewEnvironment{}
	if err := r.reader.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: name}, preview); err != nil {
		return "", fmt.Errorf("get preview %s: %w", name, err)
	}
	if preview.DeletionTimestamp != nil || preview.Status.Phase == previewv1alpha1.PhaseTerminating {
		return "", fmt.Errorf("preview %s is terminating", name)
	}
	if preview.Spec.BaseNamespace != r.cfg.Namespace {
		return "", fmt.Errorf("preview %s targets namespace %q, not %q", name, preview.Spec.BaseNamespace, r.cfg.Namespace)
	}
	if preview.Status.Sleeping || preview.Status.Phase == previewv1alpha1.PhaseSleeping {
		return "", fmt.Errorf("preview %s is sleeping", name)
	}
	// The status lists the services after ServiceProfile expansion; require it to match spec generation.
	if preview.Status.ObservedGeneration != preview.Generation || len(preview.Status.Services) == 0 {
		return "", fmt.Errorf("preview %s has not reconciled generation %d yet", name, preview.Generation)
	}
	for _, svc := range preview.Status.Services {
		if svc.TargetService == r.cfg.BackendService {
			if !svc.Ready || svc.WorkloadName == "" {
				return "", fmt.Errorf("preview %s copy of %s is not ready", name, r.cfg.BackendService)
			}
			return svc.WorkloadName, nil
		}
	}
	return r.cfg.BackendService, nil
}

func (r *Router) connTo(service string) (*grpc.ClientConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if conn, ok := r.conns[service]; ok {
		return conn, nil
	}
	host := service + "." + r.cfg.Namespace + "." + r.cfg.ServiceDomainSuffix
	// passthrough resolves the name on every connection attempt, and the short backoff lets a preview
	// that was just recreated or woken be reached within about a second.
	conn, err := grpc.NewClient("passthrough:///"+net.JoinHostPort(host, strconv.Itoa(r.cfg.BackendPort)),
		grpc.WithTransportCredentials(r.cfg.Credentials),
		grpc.WithContextDialer(r.dialer),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: 5 * time.Second,
		}))
	if err != nil {
		return nil, err
	}
	r.conns[service] = conn
	return conn, nil
}

func forwardTraceContext(ctx context.Context) context.Context {
	in, _ := metadata.FromIncomingContext(ctx)
	for _, key := range []string{"traceparent", "tracestate"} {
		for _, value := range in.Get(key) {
			ctx = metadata.AppendToOutgoingContext(ctx, key, value)
		}
	}
	return ctx
}

func validSPIFFESegment(s string) bool {
	return s != "" && s != "." && s != ".."
}

// atespaceOf reads the atespace from spiffe://<trust domain>/<kind>/<atespace>/<actor>.
func atespaceOf(message []byte, field actorField) (string, error) {
	id, seen, err := lastString(message, field.path)
	if err != nil {
		return "", err
	}
	if !seen || id == "" {
		return "", errors.New("the caller is not a SPIFFE ID")
	}
	if strings.Contains(id, "%") {
		return "", errors.New("the caller SPIFFE ID must not contain percent-encoding")
	}
	u, err := url.Parse(id)
	if err != nil || u.Scheme != "spiffe" || u.Host == "" ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" ||
		strings.Contains(u.Host, ":") {
		return "", errors.New("the caller is not a SPIFFE ID")
	}
	parts := strings.Split(u.Path, "/")
	if len(parts) != 4 || parts[0] != "" || parts[1] != field.kind || !validSPIFFESegment(parts[2]) || !validSPIFFESegment(parts[3]) {
		return "", fmt.Errorf("the caller is not a SPIFFE ID of the form spiffe://<trust domain>/%s/<atespace>/<actor>", field.kind)
	}
	return parts[2], nil
}

// lastString returns the string at path and whether the field was explicitly present on the wire.
// When a field or submessage repeats, the last explicit value (including an empty string) wins,
// matching a standard protobuf decoder so the router and backend always read the same actor.
func lastString(message []byte, path []protowire.Number) (string, bool, error) {
	var (
		found string
		seen  bool
	)
	for len(message) > 0 {
		number, wireType, n := protowire.ConsumeTag(message)
		if n < 0 {
			return "", false, protowire.ParseError(n)
		}
		message = message[n:]
		if number != path[0] || wireType != protowire.BytesType {
			if n = protowire.ConsumeFieldValue(number, wireType, message); n < 0 {
				return "", false, protowire.ParseError(n)
			}
			message = message[n:]
			continue
		}
		value, n := protowire.ConsumeBytes(message)
		if n < 0 {
			return "", false, protowire.ParseError(n)
		}
		message = message[n:]
		if len(path) == 1 {
			found = string(value)
			seen = true
			continue
		}
		nested, nestedSeen, err := lastString(value, path[1:])
		if err != nil {
			return "", false, err
		}
		if nestedSeen {
			found = nested
			seen = true
		}
	}
	return found, seen, nil
}

// rawCodec passes messages through as bytes, so fields the router doesn't know reach the backend.
type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }

func (rawCodec) Marshal(v any) ([]byte, error) {
	b, ok := v.(*[]byte)
	if !ok {
		return nil, fmt.Errorf("unexpected message type %T", v)
	}
	return *b, nil
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	b, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("unexpected message type %T", v)
	}
	*b = append([]byte(nil), data...)
	return nil
}
