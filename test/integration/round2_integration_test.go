//go:build integration

package integration

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/proxy"
)

func TestIntegration_Round2_ProxyAuthExtraRoutesAndHookOutputsInConfigMap(t *testing.T) {
	ctx := context.Background()
	ns := createTestNamespace(t, "round2")
	seedBaselineApp(t, ns, "web")
	seedBaselineApp(t, ns, "core")

	// 1) Create a PreviewEnvironment swapping ONLY "web", mounting unswapped "core-route" via ExtraHTTPRouteRefs,
	//    with a preProvision hook whose output is templated into ConfigMapOverrides ({{.HookOutput.SUBSTRATE_URL}}).
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "r2-pr", Namespace: ns},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "web",
			Image:         "ghcr.io/org/web:r2",
			TTL:           "2h",
			ConfigMapOverrides: []previewv1alpha1.ConfigMapOverride{
				{
					Name: "web-cfg",
					Data: map[string]string{
						"SUBSTRATE_ENDPOINT": "https://{{.HookOutput.SUBSTRATE_URL}}/api",
					},
				},
			},
			Hooks: &previewv1alpha1.HooksSpec{
				PreProvision: []previewv1alpha1.HookJobSpec{
					{Name: "setup-substrate", Image: "ghcr.io/org/hook:v1"},
				},
			},
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:               previewv1alpha1.RoutingModeBoth,
				HTTPRouteRef:       "web-route",
				ExtraHTTPRouteRefs: []string{"core-route"},
				BaseDomain:         "staging.example.com",
				ProxyBaseDomain:    "preview.staging.local",
			},
		},
	}
	if err := k8sClient.Create(ctx, preview); err != nil {
		t.Fatalf("create r2 PreviewEnvironment: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), preview) })

	// Create hook output Secret & mark preProvision hook Job Succeeded.
	var hookJobName string
	eventually(t, 15*time.Second, func() error {
		jobs := &batchv1.JobList{}
		if err := k8sClient.List(ctx, jobs); err != nil {
			return err
		}
		for i := range jobs.Items {
			j := &jobs.Items[i]
			if j.Namespace == ns && strings.Contains(j.Name, "r2-pr") && strings.Contains(j.Name, "setup-substrate") {
				hookJobName = j.Name
				return nil
			}
		}
		return fmt.Errorf("waiting for preProvision hook job")
	})

	if err := k8sClient.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "prev-r2-pr-hook-outputs", Namespace: ns},
		Data:       map[string][]byte{"SUBSTRATE_URL": []byte("sub-r2.internal")},
	}); err != nil {
		t.Fatalf("create hook output secret: %v", err)
	}

	eventually(t, 10*time.Second, func() error {
		j := &batchv1.Job{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: hookJobName}, j); err != nil {
			return err
		}
		j.Status.Succeeded = 1
		return k8sClient.Status().Update(ctx, j)
	})

	// Mark preview Deployment Ready and verify:
	// - status.completedHooks persists the Once hook
	// - cloned ConfigMap rendered {{.HookOutput.SUBSTRATE_URL}}
	// - extraHttpRouteRefs created a subdomain route for unswapped "core-route"
	markDeploymentReady(t, ns, "web-r2-pr", 1)

	eventually(t, 15*time.Second, func() error {
		cur := &previewv1alpha1.PreviewEnvironment{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "r2-pr"}, cur); err != nil {
			return err
		}
		if cur.Status.Phase != previewv1alpha1.PhaseReady {
			return fmt.Errorf("expected Ready, got %s", cur.Status.Phase)
		}
		if len(cur.Status.CompletedHooks) == 0 {
			return fmt.Errorf("expected CompletedHooks populated")
		}
		// Verify cloned ConfigMap rendered hook output template
		cms := &corev1.ConfigMapList{}
		if err := k8sClient.List(ctx, cms); err != nil {
			return err
		}
		foundRendered := false
		for _, cm := range cms.Items {
			if cm.Namespace == ns && strings.Contains(cm.Name, "web-cfg") && cm.Data["SUBSTRATE_ENDPOINT"] == "https://sub-r2.internal/api" {
				foundRendered = true
				break
			}
		}
		if !foundRendered {
			return fmt.Errorf("cloned ConfigMap with rendered HookOutput not found yet")
		}
		// Verify extraHttpRouteRefs route exists for core-route
		rts := &gatewayv1.HTTPRouteList{}
		if err := k8sClient.List(ctx, rts); err != nil {
			return err
		}
		foundExtra := false
		for _, rt := range rts.Items {
			if rt.Namespace == ns && strings.Contains(rt.Name, "core-route") && strings.Contains(rt.Name, "r2-pr") {
				foundExtra = true
				break
			}
		}
		if !foundExtra {
			return fmt.Errorf("extraHttpRouteRefs subdomain route for core-route not found")
		}
		return nil
	})

	// 2) Verify klados-proxy with BOTH Bearer token and Basic auth against live envtest
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("authed-ok"))
	}))
	t.Cleanup(upstream.Close)

	bearerH, err := proxy.NewHandler(k8sClient, proxy.Config{
		ProxyBaseDomain: "preview.staging.local",
		UpstreamURL:     upstream.URL,
		Namespace:       ns,
		AuthBearerToken: "secret-bearer-token",
	})
	if err != nil {
		t.Fatalf("NewHandler bearer: %v", err)
	}
	reqNoAuth := httptest.NewRequest(http.MethodGet, "http://r2-pr.preview.staging.local/", nil)
	rr := httptest.NewRecorder()
	bearerH.ServeHTTP(rr, reqNoAuth)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer token, got %d", rr.Code)
	}
	reqBearer := httptest.NewRequest(http.MethodGet, "http://r2-pr.preview.staging.local/", nil)
	reqBearer.Header.Set("Authorization", "Bearer secret-bearer-token")
	rr = httptest.NewRecorder()
	bearerH.ServeHTTP(rr, reqBearer)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid bearer token, got %d", rr.Code)
	}

	basicH, err := proxy.NewHandler(k8sClient, proxy.Config{
		ProxyBaseDomain: "preview.staging.local",
		UpstreamURL:     upstream.URL,
		Namespace:       ns,
		AuthBasic:       "dev:pass123",
	})
	if err != nil {
		t.Fatalf("NewHandler basic: %v", err)
	}
	reqBadBasic := httptest.NewRequest(http.MethodGet, "http://r2-pr.preview.staging.local/", nil)
	reqBadBasic.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("dev:wrong")))
	rr = httptest.NewRecorder()
	basicH.ServeHTTP(rr, reqBadBasic)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with bad basic auth, got %d", rr.Code)
	}
	reqBasic := httptest.NewRequest(http.MethodGet, "http://r2-pr.preview.staging.local/", nil)
	reqBasic.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("dev:pass123")))
	rr = httptest.NewRecorder()
	basicH.ServeHTTP(rr, reqBasic)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid basic auth, got %d", rr.Code)
	}
}
