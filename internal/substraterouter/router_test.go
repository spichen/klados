package substraterouter

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const (
	fetchSecret = "/substrate.credprovider.v1.CredentialProvider/FetchSecret"
	check       = "/envoy.service.auth.v3.Authorization/Check"
	gatewayID   = "spiffe://cluster.local/ns/ate-system/sa/atenet-egress"
	routerID    = "spiffe://cluster.local/ns/klados-system/sa/substrate-router"
	// envoyCheck is a CheckRequest marshaled by github.com/envoyproxy/go-control-plane/envoy v1.37.0.
	envoyCheck = "0a6b0a49120373766322427370696666653a2f2f7375627374726174652d6163746f722e6c6f63616c2f776f726b65722d666f722d6163746f722f707265766965772d70722d34322f72742d31221e121c1204504f535422032f76312a0f6170692e6578616d706c652e636f6d"
)

func secretRequest(actorID string) []byte {
	b := protowire.AppendTag(nil, 1, protowire.BytesType)
	b = protowire.AppendString(b, "ate-secret://secrets.example.com/model/key")
	b = protowire.AppendTag(b, 2, protowire.BytesType)
	return protowire.AppendString(b, actorID)
}

func nested(number protowire.Number, message []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, number, protowire.BytesType), message)
}

func preview(name, baseNamespace string, services ...previewv1alpha1.ServiceStatus) *previewv1alpha1.PreviewEnvironment {
	return &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: baseNamespace},
		Status:     previewv1alpha1.PreviewEnvironmentStatus{Services: services},
	}
}

func fakeReader(objects ...client.Object) *fake.ClientBuilder {
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...)
}

func newRouter(t *testing.T, reader client.Reader, creds credentials.TransportCredentials) *Router {
	t.Helper()
	r, err := New(reader, Config{Namespace: "staging", BackendService: "secrets", BackendPort: 50051, AtespacePrefix: "preview-", Credentials: creds})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func TestAtespaceOf(t *testing.T) {
	golden, err := hex.DecodeString(envoyCheck)
	if err != nil {
		t.Fatal(err)
	}
	source := func(principal string) []byte {
		return nested(1, nested(1, nested(4, []byte(principal))))
	}
	const actor, other = "spiffe://td/actor/preview-a/x", "spiffe://td/actor/preview-b/x"
	cases := map[string]struct {
		method  string
		message []byte
		want    string
	}{
		"envoy check":                   {check, golden, "preview-pr-42"},
		"fetch secret":                  {fetchSecret, secretRequest(actor), "preview-a"},
		"last repeated field wins":      {fetchSecret, append(secretRequest(actor), secretRequest(other)...), "preview-b"},
		"repeated messages merge":       {check, append(source("spiffe://td/worker-for-actor/a/x"), source("spiffe://td/worker-for-actor/b/x")...), "b"},
		"later message without caller":  {check, append(source("spiffe://td/worker-for-actor/a/x"), nested(1, nil)...), "a"},
		"later message clears caller":   {check, append(source("spiffe://td/worker-for-actor/a/x"), source("")...), ""},
		"unknown fields are skipped":    {fetchSecret, append(protowire.AppendVarint(protowire.AppendTag(nil, 9, protowire.VarintType), 7), secretRequest(actor)...), "preview-a"},
		"empty":                         {fetchSecret, nil, ""},
		"truncated":                     {fetchSecret, secretRequest(actor)[:60], ""},
		"wrong kind for the method":     {check, source(actor), ""},
		"no atespace":                   {fetchSecret, secretRequest("spiffe://td/actor//x"), ""},
		"extra segment":                 {fetchSecret, secretRequest("spiffe://td/actor/preview-a/x/y"), ""},
		"not spiffe":                    {fetchSecret, secretRequest("https://td/actor/preview-a/x"), ""},
		"spiffe userinfo rejected":      {fetchSecret, secretRequest("spiffe://user@td/actor/preview-a/x"), ""},
		"spiffe port rejected":          {fetchSecret, secretRequest("spiffe://td:443/actor/preview-a/x"), ""},
		"spiffe query rejected":         {fetchSecret, secretRequest("spiffe://td/actor/preview-a/x?k=v"), ""},
		"spiffe fragment rejected":      {fetchSecret, secretRequest("spiffe://td/actor/preview-a/x#frag"), ""},
		"spiffe percent-enc rejected":   {fetchSecret, secretRequest("spiffe://td/actor/preview-%2e%2e/x"), ""},
		"spiffe dot segment rejected":   {fetchSecret, secretRequest("spiffe://td/actor/../x"), ""},
		"spiffe dot actor rejected":     {fetchSecret, secretRequest("spiffe://td/actor/preview-a/."), ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := atespaceOf(tc.message, methods[tc.method])
			if got != tc.want || (err == nil) != (tc.want != "") {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

func TestBackendFor(t *testing.T) {
	swappedReady := previewv1alpha1.ServiceStatus{TargetService: "secrets", WorkloadName: "secrets-pr-1", Ready: true}
	swappedUnready := previewv1alpha1.ServiceStatus{TargetService: "secrets", WorkloadName: "secrets-pr-unready", Ready: false}
	other := previewv1alpha1.ServiceStatus{TargetService: "core", WorkloadName: "core-pr-2", Ready: true}

	sleeping := preview("pr-sleeping", "staging", swappedReady)
	sleeping.Status.Sleeping = true

	now := metav1.Now()
	terminating := preview("pr-terminating", "staging", swappedReady)
	terminating.DeletionTimestamp = &now
	terminating.Finalizers = []string{"klados.io/finalizer"}

	staleGen := preview("pr-stale-gen", "staging", other)
	staleGen.Generation = 2
	staleGen.Status.ObservedGeneration = 1

	reader := fakeReader(
		preview("pr-1", "staging", other, swappedReady),
		preview("pr-2", "staging", other),
		preview("pr-3", "staging"),
		preview("pr-4", "elsewhere", swappedReady),
		preview("pr-unready", "staging", swappedUnready),
		sleeping,
		terminating,
		staleGen,
	).Build()
	r := newRouter(t, reader, credentials.NewTLS(nil))
	for atespace, want := range map[string]string{
		"preview-pr-1":           "secrets-pr-1",
		"preview-pr-2":           "secrets",
		"preview-pr-3":           "", // not reconciled yet: refused
		"preview-pr-4":           "", // wrong baseNamespace: refused
		"preview-pr-unready":     "", // swapped copy not ready: refused
		"preview-pr-sleeping":    "", // sleeping preview: refused
		"preview-pr-terminating": "", // terminating preview: refused
		"preview-pr-stale-gen":   "", // status behind spec generation: refused
		"preview-gone":           "", // missing/deleted preview under reserved prefix: refused
		"preview-":               "", // empty preview name under reserved prefix: refused
		"baseline":               "secrets",
		"pr-1":                   "secrets",
	} {
		got, err := r.backendFor(context.Background(), atespace)
		if got != want || (err == nil) != (want != "") {
			t.Errorf("%s: got %q, %v; want %q", atespace, got, err, want)
		}
	}

	failing := fakeReader().WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("api down")
		},
	}).Build()
	if got, err := newRouter(t, failing, credentials.NewTLS(nil)).backendFor(context.Background(), "preview-pr-1"); err == nil {
		t.Errorf("fell back to %q when the preview could not be read", got)
	}
}

func TestEvictPreviewAndDomainSuffix(t *testing.T) {
	r, err := New(fakeReader().Build(), Config{
		Namespace:           "staging",
		BackendService:      "secrets",
		BackendPort:         50051,
		ServiceDomainSuffix: ".svc.cluster.local.",
		AtespacePrefix:      "preview-",
		Credentials:         credentials.NewTLS(nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.cfg.ServiceDomainSuffix != "svc.cluster.local" {
		t.Fatalf("expected trimmed ServiceDomainSuffix, got %q", r.cfg.ServiceDomainSuffix)
	}

	sharedConn, err := r.connTo("secrets")
	if err != nil {
		t.Fatal(err)
	}
	if sharedConn.Target() != "passthrough:///secrets.staging.svc.cluster.local:50051" {
		t.Fatalf("unexpected target %q", sharedConn.Target())
	}
	if _, err := r.connTo("secrets-pr-1"); err != nil {
		t.Fatal(err)
	}

	r.EvictPreview(preview("pr-1", "staging", previewv1alpha1.ServiceStatus{
		TargetService: "secrets",
		WorkloadName:  "secrets-pr-1",
		Ready:         true,
	}))
	r.Evict("secrets") // shared backend must never be evicted

	r.mu.Lock()
	_, hasPreview := r.conns["secrets-pr-1"]
	_, hasShared := r.conns["secrets"]
	r.mu.Unlock()
	if hasPreview {
		t.Fatal("expected deleted preview connection to be evicted")
	}
	if !hasShared {
		t.Fatal("expected shared backend connection to remain")
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	valid := Config{Namespace: "n", BackendService: "s", BackendPort: 1, AtespacePrefix: "p", Credentials: credentials.NewTLS(nil)}
	for name, change := range map[string]func(*Config){
		"namespace": func(c *Config) { c.Namespace = "" },
		"service":   func(c *Config) { c.BackendService = "" },
		"port":      func(c *Config) { c.BackendPort = 70000 },
		"prefix":    func(c *Config) { c.AtespacePrefix = "" },
		"creds":     func(c *Config) { c.Credentials = nil },
	} {
		cfg := valid
		change(&cfg)
		if _, err := New(nil, cfg); err == nil {
			t.Errorf("accepted a config without a valid %s", name)
		}
	}
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newCA(t *testing.T) *testCA {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: rand.Text()},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	return &testCA{cert: cert, key: key}
}

func (ca *testCA) writePool(t *testing.T, path string) string {
	t.Helper()
	writeFile(t, path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}))
	return path
}

func (ca *testCA) writeBundle(t *testing.T, path, spiffeID string, dnsNames ...string) string {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: rand.Text()},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, DNSNames: dnsNames,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if spiffeID != "" {
		id, _ := url.Parse(spiffeID)
		template.URIs = []*url.URL{id}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, key.Public(), ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, _ := x509.MarshalPKCS8PrivateKey(key)
	writeFile(t, path, append(
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...))
	return path
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

type backend struct {
	requests chan []byte
	metadata chan metadata.MD
	addr     string
}

// startBackend serves both RPCs over mTLS, accepts only the router, and answers with its own name.
func startBackend(t *testing.T, dir, name string, services, identities *testCA) *backend {
	t.Helper()
	b := &backend{requests: make(chan []byte, 10), metadata: make(chan metadata.MD, 10)}
	files := TLSFiles{
		ServerBundle: services.writeBundle(t, filepath.Join(dir, name+".pem"), "", name+".staging.svc"),
		ClientCA:     identities.writePool(t, filepath.Join(dir, name+"-client-ca.pem")),
	}
	server := grpc.NewServer(grpc.Creds(files.ServerCredentials(routerID)), grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			var request []byte
			if err := stream.RecvMsg(&request); err != nil {
				return err
			}
			md, _ := metadata.FromIncomingContext(stream.Context())
			b.requests <- request
			b.metadata <- md
			if strings.Contains(string(request), "/denied") {
				return status.Error(codes.PermissionDenied, "denied by "+name)
			}
			response := []byte(name)
			return stream.SendMsg(&response)
		}))
	b.addr = serve(t, server)
	return b
}

func serve(t *testing.T, server *grpc.Server) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

type fixture struct {
	dir                  string
	services, identities *testCA
	files                TLSFiles
	addr                 string
}

func newFixture(t *testing.T) *fixture {
	dir := t.TempDir()
	f := &fixture{dir: dir, services: newCA(t), identities: newCA(t)}
	f.files = TLSFiles{
		ServerBundle: f.services.writeBundle(t, filepath.Join(dir, "router.pem"), "", "router.klados-system.svc"),
		ServerCA:     f.services.writePool(t, filepath.Join(dir, "service-ca.pem")),
		ClientBundle: f.identities.writeBundle(t, filepath.Join(dir, "router-id.pem"), routerID),
		ClientCA:     f.identities.writePool(t, filepath.Join(dir, "identity-ca.pem")),
	}
	return f
}

func (f *fixture) callAs(t *testing.T, addr string, ca *testCA, callerID, method string, request []byte) (string, error) {
	t.Helper()
	files := TLSFiles{ServerCA: f.files.ServerCA, ClientBundle: ca.writeBundle(t, filepath.Join(t.TempDir(), "c.pem"), callerID)}
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(files.ClientCredentials()), grpc.WithAuthority("router.klados-system.svc"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-trace", "x-other", "dropped")
	var response []byte
	err = conn.Invoke(ctx, method, &request, &response, grpc.ForceCodec(rawCodec{}))
	return string(response), err
}
