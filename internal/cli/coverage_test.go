package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func writeMockKubeconfig(t *testing.T, serverURL string) string {
	t.Helper()
	cfg := clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			"mock": {Server: serverURL},
		},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{
			"user": {Token: "test-token"},
		},
		Contexts: map[string]*clientcmdapi.Context{
			"mock": {Cluster: "mock", AuthInfo: "user"},
		},
		CurrentContext: "mock",
	}
	p := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(cfg, p); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	return p
}

func TestParseSwapSpec_AllOptionsAndErrors(t *testing.T) {
	svc, err := parseSwapSpec("api=img:1,route=rt,mesh=false,container=c1,subdomain=sub,kind=Deployment,svc=api-svc,profile=prof,")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if svc.MeshRouting || svc.ContainerName != "c1" || svc.SubdomainPrefix != "sub" ||
		svc.WorkloadKind != previewv1alpha1.WorkloadKindDeployment || svc.ServiceName != "api-svc" || svc.ProfileRef != "prof" {
		t.Fatalf("unexpected parsed swap: %+v", svc)
	}

	svc2, err := parseSwapSpec("db=img:2,mesh=yes,kind=StatefulSet")
	if err != nil || !svc2.MeshRouting || svc2.WorkloadKind != previewv1alpha1.WorkloadKindStatefulSet {
		t.Fatalf("unexpected parsed statefulset swap: %+v %v", svc2, err)
	}

	svc3, err := parseSwapSpec("core,mesh,profile=core")
	if err != nil || svc3.TargetService != "core" || svc3.Image != "" || !svc3.MeshRouting || svc3.ProfileRef != "core" {
		t.Fatalf("unexpected baseline-inheriting swap: %+v %v", svc3, err)
	}

	badSpecs := []string{
		"",
		"=img:1",
		"api=",
		"api=img:1,badopt",
		"api=img:1,mesh=maybe",
		"api=img:1,kind=DaemonSet",
		"api=img:1,unknown=1",
	}
	for _, raw := range badSpecs {
		if _, err := parseSwapSpec(raw); err == nil {
			t.Errorf("expected error for %q", raw)
		}
	}
}

func TestPrintSummaryAndSummarize_AllVariants(t *testing.T) {
	dbIdx := int32(5)
	p := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "api", Image: "img:1"},
				{TargetService: "web", Image: "img:2"},
			},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			Phase:      previewv1alpha1.PhaseReady,
			PreviewURL: "https://p1.staging.local",
			Services: []previewv1alpha1.ServiceStatus{
				{TargetService: "api", Image: "img:1", Ready: true, PreviewURL: "https://api.p1.local", MeshRouteName: "api-mesh", Message: "ok"},
				{TargetService: "web", Image: "img:2", Ready: true},
			},
			PostgresDatabases: []previewv1alpha1.PostgresDatabaseStatus{
				{Name: "main", ClusterRef: "pg1", Database: "prev_main", Role: "r1", CopyMethod: "clone", Ready: true},
				{Name: "audit", ClusterRef: "pg2", Database: "prev_audit", Role: "r2", CopyMethod: "copy", Ready: true},
			},
			RedisDbIndex: &dbIdx,
			ExpiresAt:    "2026-12-26T00:00:00Z",
		},
	}

	s := summarizePreview(p)
	if s.CurlExample != "curl https://p1.staging.local" {
		t.Fatalf("unexpected non-header curl: %q", s.CurlExample)
	}
	var buf bytes.Buffer
	if err := printSummary(&buf, s, false); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{"Services:", "mesh=api-mesh", "-> https://api.p1.local", "(ok)", "Postgres:", "main (pg1/prev_main)", "Redis DB:  5"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in summary:\n%s", want, out)
		}
	}

	// Single PG with copyMethod and without copyMethod
	buf.Reset()
	_ = printSummary(&buf, PreviewSummary{Name: "s1", Namespace: "ns", Phase: previewv1alpha1.PhaseReady, PostgresDatabase: "db1", PostgresCopyMethod: "clone"}, false)
	if !strings.Contains(buf.String(), "Postgres:  db1 (clone)") {
		t.Errorf("unexpected single-pg with copyMethod:\n%s", buf.String())
	}
	buf.Reset()
	_ = printSummary(&buf, PreviewSummary{Name: "s2", Namespace: "ns", Phase: previewv1alpha1.PhaseReady, PostgresDatabase: "db2"}, false)
	if !strings.Contains(buf.String(), "Postgres:  db2\n") {
		t.Errorf("unexpected single-pg without copyMethod:\n%s", buf.String())
	}
}

func TestUpsertAndWaitForReady_UpdatesFailuresAndTimeouts(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = previewv1alpha1.AddToScheme(scheme)

	existing := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-upd", Namespace: "staging", Generation: 2},
		Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "img:old"},
		Status:     previewv1alpha1.PreviewEnvironmentStatus{Phase: previewv1alpha1.PhaseFailed, ObservedGeneration: 2},
	}
	dying := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pr-dying",
			Namespace:         "staging",
			DeletionTimestamp: &metav1.Time{Time: time.Now()},
			Finalizers:        []string{"klados.io/finalizer"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existing, dying).Build()

	// Update existing object
	updated, err := upsertPreview(ctx, c, types.NamespacedName{Namespace: "staging", Name: "pr-upd"},
		previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging", TargetService: "api", Image: "img:new"}, time.Second, 10*time.Millisecond)
	if err != nil || updated.Spec.Image != "img:new" {
		t.Fatalf("upsert update failed: %+v %v", updated, err)
	}

	// Terminating object timeout
	if _, err := upsertPreview(ctx, c, types.NamespacedName{Namespace: "staging", Name: "pr-dying"},
		previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: "staging"}, 30*time.Millisecond, 10*time.Millisecond); err == nil {
		t.Fatal("expected timeout waiting for terminating object")
	}

	// waitForReady detects PhaseFailed immediately
	if _, err := waitForReady(ctx, c, types.NamespacedName{Namespace: "staging", Name: "pr-upd"}, 2, time.Second, 10*time.Millisecond); err == nil || !strings.Contains(err.Error(), "Failed") {
		t.Fatalf("expected Failed error, got %v", err)
	}

	// waitForReady times out when generation not yet observed
	if _, err := waitForReady(ctx, c, types.NamespacedName{Namespace: "staging", Name: "pr-upd"}, 99, 35*time.Millisecond, 10*time.Millisecond); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error, got %v", err)
	}
}

func TestCLICommands_LogsStreamingFlagsAndErrorsWithMockAPIServer(t *testing.T) {
	dbIdx := int32(4)
	previewObj := previewv1alpha1.PreviewEnvironment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "klados.io/v1alpha1", Kind: "PreviewEnvironment"},
		ObjectMeta: metav1.ObjectMeta{Name: "pr-log", Namespace: "staging"},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "api", Image: "img:1", ContainerName: "app"},
				{TargetService: "worker", Image: "img:2", ContainerName: "wrk"},
			},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			Phase:            previewv1alpha1.PhaseReady,
			PostgresDatabase: "prev_db",
			RedisDbIndex:     &dbIdx,
		},
	}

	podList := corev1.PodList{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"},
		Items: []corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "api-pr-log-1", Namespace: "staging", CreationTimestamp: metav1.NewTime(time.Now())},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "api-pr-log-bad", Namespace: "staging", CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Minute))},
				Status:     corev1.PodStatus{Phase: corev1.PodPending},
			},
		},
	}

	var (
		createdMu   sync.Mutex
		lastCreated *previewv1alpha1.PreviewEnvironment
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"pods","namespaced":true,"kind":"Pod","verbs":["get","list"]}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"klados.io","versions":[{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}],"preferredVersion":{"groupVersion":"klados.io/v1alpha1","version":"v1alpha1"}}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/apis/klados.io/v1alpha1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"klados.io/v1alpha1","resources":[{"name":"previewenvironments","namespaced":true,"kind":"PreviewEnvironment","verbs":["get","list","create","update","delete"]}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/apis/klados.io/v1alpha1/namespaces/staging/previewenvironments/pr-log":
			_ = json.NewEncoder(w).Encode(previewObj)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/klados.io/v1alpha1/namespaces/staging/previewenvironments":
			_ = json.NewEncoder(w).Encode(previewv1alpha1.PreviewEnvironmentList{
				TypeMeta: metav1.TypeMeta{APIVersion: "klados.io/v1alpha1", Kind: "PreviewEnvironmentList"},
				Items:    []previewv1alpha1.PreviewEnvironment{previewObj},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/apis/klados.io/v1alpha1/namespaces/staging/previewenvironments":
			var created previewv1alpha1.PreviewEnvironment
			_ = json.NewDecoder(r.Body).Decode(&created)
			createdMu.Lock()
			cp := created.DeepCopy()
			lastCreated = cp
			createdMu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(created)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/staging/pods":
			_ = json.NewEncoder(w).Encode(podList)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/staging/pods/api-pr-log-1/log":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("line1\nline2\n"))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/staging/pods/api-pr-log-bad/log":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","message":"container creating","code":400}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/apis/klados.io/v1alpha1/namespaces/staging/previewenvironments/pr-log":
			_ = json.NewEncoder(w).Encode(previewObj)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
		}
	}))
	defer srv.Close()

	kc := writeMockKubeconfig(t, srv.URL)

	run := func(args ...string) (string, string, error) {
		cmd := NewRootCmd()
		var out, errBuf bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&errBuf)
		cmd.SetArgs(args)
		err := cmd.ExecuteContext(context.Background())
		return out.String(), errBuf.String(), err
	}

	// Single-pod logs
	out, _, err := run("--kubeconfig", kc, "--namespace", "staging", "logs", "pr-log", "--tail", "50", "--previous")
	if err != nil || !strings.Contains(out, "line1") {
		t.Fatalf("logs single pod failed: out=%q err=%v", out, err)
	}

	// --all logs streams good pod and prints stderr error for bad pod
	out, errOut, err := run("--kubeconfig", kc, "--namespace", "staging", "logs", "pr-log", "--service", "worker", "--all")
	if err != nil || !strings.Contains(out, "[api-pr-log-1] line1") || !strings.Contains(errOut, "[api-pr-log-bad]") {
		t.Fatalf("logs --all failed: out=%q errOut=%q err=%v", out, errOut, err)
	}

	// list table with PG_DB and RedisDbIndex
	out, _, err = run("--kubeconfig", kc, "--namespace", "staging", "list")
	if err != nil || !strings.Contains(out, "prev_db") || !strings.Contains(out, "4") {
		t.Fatalf("list table failed: out=%q err=%v", out, err)
	}

	// up with --pg-cluster, --redis-service, --random-header, --proxy-domain, --rewrite-service-urls
	out, _, err = run("--kubeconfig", kc, "--namespace", "staging", "up", "pr-flags",
		"--service", "api", "--image", "img:1",
		"--pg-cluster", "app-pg", "--pg-mode", "pg18-reflink",
		"--redis-service", "shared-redis", "--redis-env-extra", "CACHE_URL",
		"--random-header", "--proxy-domain", "prev.local", "--rewrite-service-urls",
	)
	if err != nil || !strings.Contains(out, "pr-flags") {
		t.Fatalf("up with pg/redis flags failed: out=%q err=%v", out, err)
	}
	createdMu.Lock()
	posted := lastCreated
	createdMu.Unlock()
	if posted == nil || posted.Spec.Postgres == nil || posted.Spec.Postgres.ClusterRef != "app-pg" ||
		posted.Spec.Redis == nil || posted.Spec.Redis.ServiceRef != "shared-redis" || len(posted.Spec.Redis.EnvVarNames) != 1 || posted.Spec.Redis.EnvVarNames[0] != "CACHE_URL" ||
		posted.Spec.Routing == nil || posted.Spec.Routing.ProxyBaseDomain != "prev.local" || !posted.Spec.Routing.RewriteServiceURLs ||
		posted.Spec.Routing.RandomHeaderValue == nil || !*posted.Spec.Routing.RandomHeaderValue {
		t.Fatalf("posted PreviewEnvironmentSpec did not reflect CLI flags: %+v", posted)
	}

	// up validation errors & baseline image inheritance
	if _, _, err := run("--kubeconfig", kc, "up", "bad1"); err == nil {
		t.Fatal("expected error when neither --swap nor --service provided")
	}
	if _, _, err := run("--kubeconfig", kc, "up", "bad2", "--swap", "api="); err == nil {
		t.Fatal("expected error on bad --swap (empty image after '=')")
	}
	if _, _, err := run("--kubeconfig", kc, "up", "bad2b", "--service", "api", "--image", ""); err == nil {
		t.Fatal("expected error on explicit empty --image")
	}
	if _, _, err := run("--kubeconfig", kc, "up", "bad3", "--service", "api", "--image", "img:1", "--env", "NOEQUALS"); err == nil {
		t.Fatal("expected error on bad --env")
	}
	if out, _, err := run("--kubeconfig", kc, "up", "pr-inherit", "--service", "core", "--no-pg", "--no-redis"); err != nil || !strings.Contains(out, "pr-inherit") {
		t.Fatalf("expected --service without --image to inherit baseline image: out=%q err=%v", out, err)
	}

	// Invalid kubeconfig error path
	if _, _, err := run("--kubeconfig", "/nonexistent/kubeconfig/file", "status", "pr-log"); err == nil {
		t.Fatal("expected error on missing kubeconfig")
	}

	// down --wait timeout when object never disappears
	if _, _, err := run("--kubeconfig", kc, "--namespace", "staging", "down", "pr-log", "--wait", "--timeout", "30ms"); err == nil {
		t.Fatal("expected timeout on down --wait")
	}
}
