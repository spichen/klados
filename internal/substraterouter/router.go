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
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	// AtespacePrefix plus the preview name is the preview's atespace. It must not be empty, so that a
	// preview can never take over an atespace of the baseline.
	AtespacePrefix string
	// Credentials dial the shared backend and the preview copies.
	Credentials credentials.TransportCredentials
}

// Router forwards each call to the backend that serves the calling actor's atespace.
type Router struct {
	reader client.Reader
	cfg    Config
	dialer func(context.Context, string) (net.Conn, error)

	mu sync.Mutex
	// shortcut: connections of deleted previews stay (idle) until a restart; evict them if a router
	// ever serves thousands of previews between restarts.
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
	dialer := func(ctx context.Context, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	return &Router{reader: reader, cfg: cfg, dialer: dialer, conns: map[string]*grpc.ClientConn{}}, nil
}

// NewServer returns a gRPC server that serves only the calls r routes.
func (r *Router) NewServer(creds credentials.TransportCredentials) *grpc.Server {
	return grpc.NewServer(grpc.Creds(creds), grpc.ForceServerCodec(rawCodec{}), grpc.UnknownServiceHandler(r.handle))
}

// Close closes the backend connections.
func (r *Router) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, conn := range r.conns {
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
// backend, else the shared one. It never falls back to the shared one when the answer is unknown.
func (r *Router) backendFor(ctx context.Context, atespace string) (string, error) {
	name, ok := strings.CutPrefix(atespace, r.cfg.AtespacePrefix)
	if !ok || name == "" {
		return r.cfg.BackendService, nil
	}
	preview := &previewv1alpha1.PreviewEnvironment{}
	err := r.reader.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: name}, preview)
	if apierrors.IsNotFound(err) {
		return r.cfg.BackendService, nil
	}
	if err != nil {
		return "", fmt.Errorf("get preview %s: %w", name, err)
	}
	if preview.Spec.BaseNamespace != r.cfg.Namespace {
		return r.cfg.BackendService, nil
	}
	// The status lists the services after ServiceProfile expansion; the spec does not.
	if len(preview.Status.Services) == 0 {
		return "", fmt.Errorf("preview %s has not reported its services yet", name)
	}
	for _, svc := range preview.Status.Services {
		if svc.TargetService == r.cfg.BackendService {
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
	host := service + "." + r.cfg.Namespace + ".svc"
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

// atespaceOf reads the atespace from spiffe://<trust domain>/<kind>/<atespace>/<actor>.
func atespaceOf(message []byte, field actorField) (string, error) {
	id, err := lastString(message, field.path)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(id)
	if err != nil || u.Scheme != "spiffe" || u.Host == "" {
		return "", errors.New("the caller is not a SPIFFE ID")
	}
	parts := strings.Split(u.Path, "/")
	if len(parts) != 4 || parts[1] != field.kind || parts[2] == "" || parts[3] == "" {
		return "", fmt.Errorf("the caller is not a SPIFFE ID of the form spiffe://<trust domain>/%s/<atespace>/<actor>", field.kind)
	}
	return parts[2], nil
}

// lastString returns the string at path. When a field repeats, the last value wins, as in a protobuf
// decoder, so the router and the backend always read the same actor.
func lastString(message []byte, path []protowire.Number) (string, error) {
	var found string
	for len(message) > 0 {
		number, wireType, n := protowire.ConsumeTag(message)
		if n < 0 {
			return "", protowire.ParseError(n)
		}
		message = message[n:]
		if number != path[0] || wireType != protowire.BytesType {
			if n = protowire.ConsumeFieldValue(number, wireType, message); n < 0 {
				return "", protowire.ParseError(n)
			}
			message = message[n:]
			continue
		}
		value, n := protowire.ConsumeBytes(message)
		if n < 0 {
			return "", protowire.ParseError(n)
		}
		message = message[n:]
		if len(path) == 1 {
			found = string(value)
			continue
		}
		nested, err := lastString(value, path[1:])
		if err != nil {
			return "", err
		}
		if nested != "" {
			found = nested
		}
	}
	return found, nil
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
