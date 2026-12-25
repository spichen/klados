package substraterouter

import (
	"bytes"
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func actorID(atespace, actor string) string { return "spiffe://td/actor/" + atespace + "/" + actor }

func TestRouterOverMutualTLS(t *testing.T) {
	f := newFixture(t)
	shared := startBackend(t, f.dir, "secrets", f.services, f.identities)
	copy1 := startBackend(t, f.dir, "secrets-pr-1", f.services, f.identities)
	reader := fakeReader(
		preview("pr-1", "staging", previewv1alpha1.ServiceStatus{TargetService: "secrets", WorkloadName: "secrets-pr-1", Ready: true}),
		preview("pr-2", "staging", previewv1alpha1.ServiceStatus{TargetService: "secrets", WorkloadName: "secrets-pr-2", Ready: true}),
		preview("pr-3", "staging", previewv1alpha1.ServiceStatus{TargetService: "secrets", WorkloadName: "secrets-pr-3", Ready: true}),
	).Build()
	router := newRouter(t, reader, f.files.ClientCredentials())
	// Stands in for cluster DNS; the certificate check still uses the Service name.
	addrs := map[string]string{
		"secrets.staging.svc:50051":      shared.addr,
		"secrets-pr-1.staging.svc:50051": copy1.addr,
		// The server behind this name holds a certificate for another Service.
		"secrets-pr-3.staging.svc:50051": shared.addr,
	}
	router.dialer = func(ctx context.Context, name string) (net.Conn, error) {
		addr, ok := addrs[name]
		if !ok {
			return nil, errors.New("no such host " + name)
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	addr := serve(t, router.NewServer(f.files.ServerCredentials(gatewayID)))
	call := func(method string, request []byte) (string, error) {
		return f.callAs(t, addr, f.identities, gatewayID, method, request)
	}

	request := append(secretRequest(actorID("preview-pr-1", "x")), nested(99, []byte("future field"))...)
	if got, err := call(fetchSecret, request); err != nil || got != "secrets-pr-1" {
		t.Fatalf("preview actor: got %q, %v", got, err)
	}
	if got := <-copy1.requests; !bytes.Equal(got, request) {
		t.Errorf("the request changed on the way: %x", got)
	}
	md := <-copy1.metadata
	if got := md.Get("traceparent"); len(got) != 1 || len(md.Get("x-other")) != 0 {
		t.Errorf("forwarded metadata: %v", md)
	}

	if got, err := call(fetchSecret, secretRequest(actorID("baseline", "x"))); err != nil || got != "secrets" {
		t.Errorf("baseline actor: got %q, %v", got, err)
	}
	checkRequest := nested(1, nested(1, nested(4, []byte("spiffe://td/worker-for-actor/preview-pr-1/x"))))
	if got, err := call(check, checkRequest); err != nil || got != "secrets-pr-1" {
		t.Errorf("check: got %q, %v", got, err)
	}

	_, err := call(fetchSecret, secretRequest(actorID("preview-pr-1", "denied")))
	if s := status.Convert(err); s.Code() != codes.PermissionDenied || s.Message() != "denied by secrets-pr-1" {
		t.Errorf("backend denial: got %v", err)
	}

	sharedCalls := len(shared.requests)
	for name, tc := range map[string]struct {
		method  string
		request []byte
		want    codes.Code
	}{
		"preview copy is down":            {fetchSecret, secretRequest(actorID("preview-pr-2", "x")), codes.Unavailable},
		"copy has another's certificate":  {fetchSecret, secretRequest(actorID("preview-pr-3", "x")), codes.Unavailable},
		"request names no actor":          {fetchSecret, nil, codes.PermissionDenied},
		"method the router doesn't serve": {"/other.Service/Call", request, codes.Unimplemented},
	} {
		if _, err := call(tc.method, tc.request); status.Code(err) != tc.want {
			t.Errorf("%s: got %v, want %s", name, err, tc.want)
		}
	}
	if len(shared.requests) != sharedCalls {
		t.Error("a refused call reached the shared backend")
	}

	valid := secretRequest(actorID("baseline", "x"))
	if _, err := f.callAs(t, addr, f.identities, "spiffe://cluster.local/ns/staging/sa/other", fetchSecret, valid); err == nil {
		t.Error("accepted a caller that is not the gateway")
	}
	if _, err := f.callAs(t, addr, newCA(t), gatewayID, fetchSecret, valid); err == nil {
		t.Error("accepted a gateway certificate from another CA")
	}
	if len(shared.requests) != sharedCalls {
		t.Error("a rejected caller reached the shared backend")
	}

	// Substrate rotates the certificates: a new gateway CA works without a restart, the old one stops.
	rotated := newCA(t)
	rotated.writePool(t, f.files.ClientCA)
	if _, err := f.callAs(t, addr, rotated, gatewayID, fetchSecret, valid); err != nil {
		t.Errorf("after rotation: %v", err)
	}
	if _, err := f.callAs(t, addr, f.identities, gatewayID, fetchSecret, valid); err == nil {
		t.Error("accepted a certificate from the CA that was rotated out")
	}
}

func TestTLSFilesCheck(t *testing.T) {
	f := newFixture(t)
	if err := f.files.Check(); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(f.dir, "empty.pem")
	writeFile(t, empty, nil)
	for _, change := range []func(*TLSFiles){
		func(c *TLSFiles) { c.ServerBundle = "" },
		func(c *TLSFiles) { c.ClientBundle = f.files.ServerCA },
		func(c *TLSFiles) { c.ServerCA = empty },
		func(c *TLSFiles) { c.ClientCA = "" },
	} {
		files := f.files
		change(&files)
		if files.Check() == nil {
			t.Errorf("accepted %+v", files)
		}
	}
}
