package controller

import (
	"context"
	"encoding/json"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

func boolPtr(b bool) *bool    { return &b }
func int64Ptr(i int64) *int64 { return &i }
func strPtr(s string) *string { return &s }

func TestManifestPatchReconcileAndProfileLockPrecedence(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	baselineDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "api"},
					Annotations: map[string]string{
						"prometheus.io/scrape": "true",
						"obsolete-ann":         "old",
					},
				},
				Spec: corev1.PodSpec{
					ServiceAccountName: "api-sa",
					Containers: []corev1.Container{
						{
							Name:  "api",
							Image: "ghcr.io/org/api:v1",
							Args:  []string{"--serve"},
							Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
							Env: []corev1.EnvVar{
								{Name: "DISABLE_SWEEP", Value: "false"},
								{Name: "LOG_LEVEL", Value: "info"},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "app-cfg", MountPath: "/etc/app"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name:         "app-cfg",
							VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "api-config"}}},
						},
						{
							Name:         "sessions",
							VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
						},
					},
				},
			},
		},
	}

	baselineSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "api"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080)}},
		},
	}

	baselineCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "api-config", Namespace: "staging"},
		Data: map[string]string{
			"mode":       "staging",
			"legacy_key": "remove-me",
		},
	}

	// Locked ServiceProfile forces DISABLE_SWEEP=true even if PR chart tries to set DISABLE_SWEEP=false!
	profile := &previewv1alpha1.ServiceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: previewv1alpha1.ServiceProfileSpec{
			LockOverrides:          boolPtr(true),
			AllowedImageRegistries: []string{"ghcr.io/org/"},
			Workloads: []previewv1alpha1.ServiceProfileWorkload{
				{
					TargetService: "api",
					EnvOverrides: []previewv1alpha1.EnvVarOverride{
						{Name: "DISABLE_SWEEP", Value: "true"},
					},
				},
			},
		},
	}

	// PR chart patch: updates args, adds livenessProbe, adds metrics port, adds a sidecar,
	// adds safe hardening securityContext, adds a new ConfigMap volume, and tries to set DISABLE_SWEEP=false.
	patchJSON := `{
		"containers": [
			{
				"name": "api",
				"args": ["--serve", "--feature-v2"],
				"env": [
					{"name": "DISABLE_SWEEP", "value": "false"},
					{"name": "FEATURE_V2", "value": "enabled"}
				],
				"ports": [
					{"name": "http", "containerPort": 8080},
					{"name": "metrics", "containerPort": 9090}
				],
				"livenessProbe": {
					"httpGet": {"path": "/healthz", "port": 8080}
				},
				"securityContext": {
					"runAsNonRoot": true,
					"runAsUser": 1000,
					"readOnlyRootFilesystem": true,
					"allowPrivilegeEscalation": false,
					"capabilities": {"drop": ["ALL"], "add": ["NET_BIND_SERVICE"]}
				},
				"volumeMounts": [
					{"name": "extra-cfg", "mountPath": "/etc/extra"}
				]
			},
			{
				"name": "otel-sidecar",
				"image": "ghcr.io/org/otel:v2"
			}
		],
		"volumes": [
			{"name": "extra-cfg", "configMap": {"name": "api-extra-config"}}
		]
	}`

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-77", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			ConfigMapOverrides: []previewv1alpha1.ConfigMapOverride{
				{
					Name:       "api-config",
					Data:       map[string]string{"mode": "pr-77", "new_key": "hello"},
					RemoveKeys: []string{"legacy_key"},
				},
				{
					Name: "api-extra-config",
					Data: map[string]string{"extra.yaml": "enabled: true"},
				},
			},
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "api",
					Image:         "ghcr.io/org/api:pr-77",
					Manifest: &previewv1alpha1.ServiceManifestOverride{
						PodSpecPatch:         &runtime.RawExtension{Raw: []byte(patchJSON)},
						PodAnnotations:       map[string]string{"prometheus.io/port": "9090"},
						RemovePodAnnotations: []string{"obsolete-ann"},
						Service: &previewv1alpha1.ServiceManifestSpec{
							Ports: []corev1.ServicePort{
								{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080)},
								{Name: "metrics", Port: 9090, TargetPort: intstr.FromInt(9090)},
							},
						},
					},
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(baselineDeploy, baselineSvc, baselineCM, profile, preview).
		Build()

	r := &PreviewEnvironmentReconciler{
		Client: c,
		Scheme: scheme,
		Policy: &PolicyConfig{AllowedImageRegistries: []string{"ghcr.io/org/"}},
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-77"}}
	// First reconcile attaches finalizer + random header token.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	// Second reconcile creates patched preview Deployment, Service, and cloned/new ConfigMaps.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}

	// Verify preview Deployment has patched args, probes, ports, sidecar, annotations,
	// rewired ConfigMaps, AND locked DISABLE_SWEEP=true!
	prevDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-pr-77"}, prevDeploy); err != nil {
		t.Fatalf("get preview Deployment: %v", err)
	}
	if prevDeploy.Spec.Template.Spec.ServiceAccountName != "api-sa" {
		t.Fatalf("expected baseline SA api-sa preserved, got %q", prevDeploy.Spec.Template.Spec.ServiceAccountName)
	}
	if len(prevDeploy.Spec.Template.Spec.Containers) != 2 {
		t.Fatalf("expected 2 containers (api + otel-sidecar), got %d", len(prevDeploy.Spec.Template.Spec.Containers))
	}

	var apiCtr, sidecarCtr *corev1.Container
	for i := range prevDeploy.Spec.Template.Spec.Containers {
		switch prevDeploy.Spec.Template.Spec.Containers[i].Name {
		case "api":
			apiCtr = &prevDeploy.Spec.Template.Spec.Containers[i]
		case "otel-sidecar":
			sidecarCtr = &prevDeploy.Spec.Template.Spec.Containers[i]
		}
	}
	if apiCtr == nil || sidecarCtr == nil {
		t.Fatalf("expected both api and otel-sidecar containers")
	}
	if apiCtr.Image != "ghcr.io/org/api:pr-77" {
		t.Fatalf("expected api image ghcr.io/org/api:pr-77, got %q", apiCtr.Image)
	}
	if sidecarCtr.Image != "ghcr.io/org/otel:v2" {
		t.Fatalf("expected sidecar image ghcr.io/org/otel:v2, got %q", sidecarCtr.Image)
	}
	if len(apiCtr.Args) != 2 || apiCtr.Args[1] != "--feature-v2" {
		t.Fatalf("expected patched args [--serve --feature-v2], got %v", apiCtr.Args)
	}
	if apiCtr.LivenessProbe == nil || apiCtr.LivenessProbe.HTTPGet == nil || apiCtr.LivenessProbe.HTTPGet.Path != "/healthz" {
		t.Fatalf("expected patched livenessProbe /healthz, got %+v", apiCtr.LivenessProbe)
	}
	envMap := map[string]string{}
	for _, e := range apiCtr.Env {
		envMap[e.Name] = e.Value
	}
	if envMap["DISABLE_SWEEP"] != "true" {
		t.Fatalf("expected locked ServiceProfile DISABLE_SWEEP=true to beat PR patch, got %q", envMap["DISABLE_SWEEP"])
	}
	if envMap["FEATURE_V2"] != "enabled" {
		t.Fatalf("expected PR env FEATURE_V2=enabled, got %q", envMap["FEATURE_V2"])
	}

	// Verify annotations diff applied.
	if prevDeploy.Spec.Template.Annotations["prometheus.io/port"] != "9090" {
		t.Fatalf("expected added annotation prometheus.io/port=9090, got %v", prevDeploy.Spec.Template.Annotations)
	}
	if _, exists := prevDeploy.Spec.Template.Annotations["obsolete-ann"]; exists {
		t.Fatalf("expected obsolete-ann to be removed")
	}

	// Verify ConfigMap overrides (including RemoveKeys and brand-new api-extra-config) were created & rewired.
	cmNameByVol := map[string]string{}
	for _, v := range prevDeploy.Spec.Template.Spec.Volumes {
		if v.ConfigMap != nil {
			cmNameByVol[v.Name] = v.ConfigMap.Name
		}
	}
	clonedCfg := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: cmNameByVol["app-cfg"]}, clonedCfg); err != nil {
		t.Fatalf("get cloned api-config: %v", err)
	}
	if clonedCfg.Data["mode"] != "pr-77" || clonedCfg.Data["new_key"] != "hello" {
		t.Fatalf("unexpected cloned api-config data: %v", clonedCfg.Data)
	}
	if _, exists := clonedCfg.Data["legacy_key"]; exists {
		t.Fatalf("expected legacy_key to be deleted via RemoveKeys")
	}
	extraCfg := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: cmNameByVol["extra-cfg"]}, extraCfg); err != nil {
		t.Fatalf("get new api-extra-config: %v", err)
	}
	if extraCfg.Data["extra.yaml"] != "enabled: true" {
		t.Fatalf("unexpected new api-extra-config data: %v", extraCfg.Data)
	}

	// Verify preview Service got both ports (80 and 9090) while baseline Service was untouched.
	prevSvc := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-pr-77"}, prevSvc); err != nil {
		t.Fatalf("get preview Service: %v", err)
	}
	if len(prevSvc.Spec.Ports) != 2 || prevSvc.Spec.Ports[1].Port != 9090 {
		t.Fatalf("expected preview Service with ports [80, 9090], got %+v", prevSvc.Spec.Ports)
	}
	unchangedBaseSvc := &corev1.Service{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api"}, unchangedBaseSvc)
	if len(unchangedBaseSvc.Spec.Ports) != 1 {
		t.Fatalf("baseline Service must never be mutated")
	}

	// Verify status reflects ManifestPatched=true, CreatedFromManifest=false.
	updatedPreview := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, updatedPreview)
	if len(updatedPreview.Status.Services) != 1 || !updatedPreview.Status.Services[0].ManifestPatched || updatedPreview.Status.Services[0].CreatedFromManifest {
		t.Fatalf("expected ManifestPatched=true, CreatedFromManifest=false, got %+v", updatedPreview.Status.Services)
	}
}

func TestManifestNewWorkloadAndHTTPRouteOverrides(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	// Baseline has only `api` + `app-route`; PR adds brand-new `orders` Deployment + Service,
	// brand-new `cache-sts` StatefulSet, updates `app-route` to add `/orders -> orders:8080`,
	// AND adds a brand-new HTTPRoute `orders-admin-route`.
	baselineDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "api",
							Image: "ghcr.io/org/api:v1",
							Env:   []corev1.EnvVar{{Name: "ORDERS_URL", Value: "http://orders:8080"}},
						},
					},
				},
			},
		},
	}
	baselineSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Name: "http", Port: 8080, TargetPort: intstr.FromInt(8080)}},
		},
	}
	pathPrefix := gatewayv1.PathMatchPathPrefix
	apiPath := "/api"
	ordersPath := "/orders"
	adminPath := "/orders-admin"
	port8080 := gatewayv1.PortNumber(8080)

	baselineRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "app-route", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{
				ParentRefs: []gatewayv1.ParentReference{{Name: "staging-gw"}},
			},
			Hostnames: []gatewayv1.Hostname{"staging.example.com"},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &pathPrefix, Value: &apiPath}}},
					BackendRefs: []gatewayv1.HTTPBackendRef{
						{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "api", Port: &port8080}}},
					},
				},
			},
		},
	}

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-88", Namespace: "staging", Generation: 1},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:               previewv1alpha1.RoutingModeBoth,
				BaseDomain:         "staging.example.com",
				RewriteServiceURLs: true,
				HTTPRouteOverrides: []previewv1alpha1.HTTPRouteOverride{
					{
						Name: "app-route",
						Rules: []gatewayv1.HTTPRouteRule{
							{
								Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &pathPrefix, Value: &apiPath}}},
								BackendRefs: []gatewayv1.HTTPBackendRef{
									{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "api", Port: &port8080}}},
								},
							},
							{
								Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &pathPrefix, Value: &ordersPath}}},
								BackendRefs: []gatewayv1.HTTPBackendRef{
									{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "orders", Port: &port8080}}},
								},
							},
						},
					},
					{
						Name:            "orders-admin-route",
						CreateIfMissing: true,
						ParentRefs:      []gatewayv1.ParentReference{{Name: "staging-gw"}},
						Hostnames:       []gatewayv1.Hostname{"staging.example.com"},
						Rules: []gatewayv1.HTTPRouteRule{
							{
								Matches: []gatewayv1.HTTPRouteMatch{{Path: &gatewayv1.HTTPPathMatch{Type: &pathPrefix, Value: &adminPath}}},
								BackendRefs: []gatewayv1.HTTPBackendRef{
									{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "orders", Port: &port8080}}},
								},
							},
						},
					},
				},
			},
			Services: []previewv1alpha1.ServiceOverride{
				{
					TargetService: "api",
					Image:         "ghcr.io/org/api:pr-88",
					HTTPRouteRef:  "app-route",
				},
				{
					TargetService: "orders",
					Image:         "ghcr.io/org/orders:pr-88",
					HTTPRouteRef:  "app-route",
					Manifest: &previewv1alpha1.ServiceManifestOverride{
						CreateIfMissing: true,
						PodTemplate: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:  "orders",
										Image: "ghcr.io/org/orders:pr-88",
										Ports: []corev1.ContainerPort{{ContainerPort: 8080}},
									},
								},
							},
						},
						Service: &previewv1alpha1.ServiceManifestSpec{
							CreateIfMissing: true,
							Ports:           []corev1.ServicePort{{Name: "http", Port: 8080, TargetPort: intstr.FromInt(8080)}},
						},
					},
				},
				{
					TargetService: "cache-sts",
					WorkloadKind:  previewv1alpha1.WorkloadKindStatefulSet,
					Image:         "ghcr.io/org/cache:pr-88",
					Manifest: &previewv1alpha1.ServiceManifestOverride{
						CreateIfMissing: true,
						PodTemplate: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{Name: "cache", Image: "ghcr.io/org/cache:pr-88"},
								},
							},
						},
						VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
							{
								ObjectMeta: metav1.ObjectMeta{Name: "data"},
								Spec: corev1.PersistentVolumeClaimSpec{
									AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
									Resources: corev1.VolumeResourceRequirements{
										Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(baselineDeploy, baselineSvc, baselineRoute, preview).
		Build()

	r := &PreviewEnvironmentReconciler{
		Client: c,
		Scheme: scheme,
		Policy: &PolicyConfig{AllowedImageRegistries: []string{"ghcr.io/org/"}},
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-88"}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}

	// 1. Verify brand-new Deployment + Service + StatefulSet were created!
	ordersDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "orders-pr-88"}, ordersDeploy); err != nil {
		t.Fatalf("expected brand-new Deployment orders-pr-88: %v", err)
	}
	ordersSvc := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "orders-pr-88"}, ordersSvc); err != nil {
		t.Fatalf("expected brand-new Service orders-pr-88: %v", err)
	}
	cacheSts := &appsv1.StatefulSet{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "cache-sts-pr-88"}, cacheSts); err != nil {
		t.Fatalf("expected brand-new StatefulSet cache-sts-pr-88: %v", err)
	}
	if len(cacheSts.Spec.VolumeClaimTemplates) != 1 || cacheSts.Spec.VolumeClaimTemplates[0].Name != "data" {
		t.Fatalf("expected StatefulSet VCT 'data', got %+v", cacheSts.Spec.VolumeClaimTemplates)
	}

	// 2. Verify rewriteServiceUrls rewrote ORDERS_URL in api-pr-88 to http://orders-pr-88:8080!
	apiDeploy := &appsv1.Deployment{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-pr-88"}, apiDeploy)
	foundRewritten := false
	for _, e := range apiDeploy.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "ORDERS_URL" && e.Value == "http://orders-pr-88:8080" {
			foundRewritten = true
		}
	}
	if !foundRewritten {
		t.Fatalf("expected ORDERS_URL rewritten to http://orders-pr-88:8080, got %+v", apiDeploy.Spec.Template.Spec.Containers[0].Env)
	}

	// 3. Verify overridden app-route header route has BOTH /api -> api-pr-88 AND /orders -> orders-pr-88
	// while baseline app-route still has only 1 rule!
	hdrRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "app-route-hdr-pr-88"}, hdrRoute); err != nil {
		t.Fatalf("get app-route-hdr-pr-88: %v", err)
	}
	if len(hdrRoute.Spec.Rules) != 2 {
		t.Fatalf("expected 2 rules on overridden header route, got %d", len(hdrRoute.Spec.Rules))
	}
	if string(hdrRoute.Spec.Rules[1].BackendRefs[0].Name) != "orders-pr-88" {
		t.Fatalf("expected /orders backend rewritten to orders-pr-88, got %q", hdrRoute.Spec.Rules[1].BackendRefs[0].Name)
	}
	unchangedBaseRoute := &gatewayv1.HTTPRoute{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "app-route"}, unchangedBaseRoute)
	if len(unchangedBaseRoute.Spec.Rules) != 1 {
		t.Fatalf("baseline HTTPRoute must never be mutated, got %d rules", len(unchangedBaseRoute.Spec.Rules))
	}

	// 4. Verify brand-new orders-admin-route header route was created with header match & orders-pr-88 backend!
	newHdrRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "orders-admin-route-hdr-pr-88"}, newHdrRoute); err != nil {
		t.Fatalf("expected brand-new header HTTPRoute orders-admin-route-hdr-pr-88: %v", err)
	}
	if string(newHdrRoute.Spec.Rules[0].BackendRefs[0].Name) != "orders-pr-88" {
		t.Fatalf("expected brand-new route backend orders-pr-88, got %q", newHdrRoute.Spec.Rules[0].BackendRefs[0].Name)
	}
	if len(newHdrRoute.Spec.Rules[0].Matches[0].Headers) == 0 {
		t.Fatalf("expected preview header match on brand-new header route")
	}

	// 5. Verify teardown cleans up all created workloads, Services, and HTTPRoutes.
	latest := &previewv1alpha1.PreviewEnvironment{}
	_ = c.Get(ctx, req.NamespacedName, latest)
	_ = c.Delete(ctx, latest)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("delete reconcile: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "orders-pr-88"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected orders-pr-88 deleted on teardown, got err=%v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "orders-admin-route-hdr-pr-88"}, &gatewayv1.HTTPRoute{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected orders-admin-route-hdr-pr-88 deleted on teardown, got err=%v", err)
	}
}

func TestManifestSecurityPolicies(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)

	rawPatch := func(v any) *runtime.RawExtension {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return &runtime.RawExtension{Raw: b}
	}

	basePreview := func(m *previewv1alpha1.ServiceManifestOverride) *previewv1alpha1.PreviewEnvironment {
		return &previewv1alpha1.PreviewEnvironment{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-sec", Namespace: "staging"},
			Spec: previewv1alpha1.PreviewEnvironmentSpec{
				BaseNamespace: "staging",
				Services: []previewv1alpha1.ServiceOverride{
					{TargetService: "api", Image: "ghcr.io/org/api:pr-1", Manifest: m},
				},
			},
		}
	}

	cases := []struct {
		name       string
		preview    *previewv1alpha1.PreviewEnvironment
		policy     *previewv1alpha1.KladosPolicy
		wantReason string
	}{
		{
			name: "disallowed sidecar image in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"containers": []map[string]any{{"name": "evil", "image": "evil.io/miner:latest"}},
				}),
			}),
			wantReason: "ImageNotAllowed",
		},
		{
			name: "disallowed initContainer image in podTemplate",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				CreateIfMissing: true,
				PodTemplate: &corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers:     []corev1.Container{{Name: "app", Image: "ghcr.io/org/app:v1"}},
						InitContainers: []corev1.Container{{Name: "init", Image: "docker.io/evil/init:v1"}},
					},
				},
			}),
			wantReason: "ImageNotAllowed",
		},
		{
			name: "serviceAccountName override in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{"serviceAccountName": "cluster-admin"}),
			}),
			wantReason: "ManifestServiceAccountDenied",
		},
		{
			name: "automountServiceAccountToken=true in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{"automountServiceAccountToken": true}),
			}),
			wantReason: "ManifestServiceAccountDenied",
		},
		{
			name: "hostNetwork in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{"hostNetwork": true}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "privileged container in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"containers": []map[string]any{
						{"name": "api", "securityContext": map[string]any{"privileged": true}},
					},
				}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "allowPrivilegeEscalation=true in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"containers": []map[string]any{
						{"name": "api", "securityContext": map[string]any{"allowPrivilegeEscalation": true}},
					},
				}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "runAsUser=0 in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"securityContext": map[string]any{"runAsUser": 0},
				}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "SYS_ADMIN capability in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"containers": []map[string]any{
						{"name": "api", "securityContext": map[string]any{"capabilities": map[string]any{"add": []string{"SYS_ADMIN"}}}},
					},
				}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "hostPort in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"containers": []map[string]any{
						{"name": "api", "ports": []map[string]any{{"containerPort": 8080, "hostPort": 80}}},
					},
				}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "hostPath volume in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"volumes": []map[string]any{{"name": "host", "hostPath": map[string]any{"path": "/etc"}}},
				}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "arbitrary PVC volume in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"volumes": []map[string]any{{"name": "pg", "persistentVolumeClaim": map[string]any{"claimName": "staging-pg-1"}}},
				}),
			}),
			wantReason: "UnsafeManifestOverride",
		},
		{
			name: "protected secret ref in podSpecPatch",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"containers": []map[string]any{
						{"name": "api", "env": []map[string]any{
							{"name": "PW", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "main-pg-superuser", "key": "password"}}},
						}},
					},
				}),
			}),
			wantReason: "ProtectedSecretDenied",
		},
		{
			name: "caller secret ref blocked by KladosPolicy.blockCallerSecretRefs",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"containers": []map[string]any{
						{"name": "api", "envFrom": []map[string]any{{"secretRef": map[string]any{"name": "app-creds"}}}},
					},
				}),
			}),
			policy: &previewv1alpha1.KladosPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "staging"},
				Spec:       previewv1alpha1.KladosPolicySpec{BlockCallerSecretRefs: true},
			},
			wantReason: "CallerSecretRefDenied",
		},
		{
			name: "root-level $patch directive rejected",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{"$patch": "replace"}),
			}),
			wantReason: "InvalidManifestPatch",
		},
		{
			name: "KladosPolicy.blockManifestOverrides blocks patches",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodAnnotations: map[string]string{"foo": "bar"},
			}),
			policy: &previewv1alpha1.KladosPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "staging"},
				Spec:       previewv1alpha1.KladosPolicySpec{BlockManifestOverrides: true},
			},
			wantReason: "ManifestOverridesDenied",
		},
		{
			name: "KladosPolicy.blockNewWorkloads blocks createIfMissing",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				CreateIfMissing: true,
				PodTemplate: &corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "ghcr.io/org/api:pr-1"}}},
				},
			}),
			policy: &previewv1alpha1.KladosPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "staging"},
				Spec:       previewv1alpha1.KladosPolicySpec{BlockNewWorkloads: true},
			},
			wantReason: "NewWorkloadsDenied",
		},
		{
			name: "HTTPRouteOverride cross-namespace backend rejected",
			preview: &previewv1alpha1.PreviewEnvironment{
				ObjectMeta: metav1.ObjectMeta{Name: "pr-sec", Namespace: "staging"},
				Spec: previewv1alpha1.PreviewEnvironmentSpec{
					BaseNamespace: "staging",
					Services:      []previewv1alpha1.ServiceOverride{{TargetService: "api", Image: "ghcr.io/org/api:pr-1"}},
					Routing: &previewv1alpha1.RoutingSpec{
						HTTPRouteOverrides: []previewv1alpha1.HTTPRouteOverride{
							{
								Name: "app-route",
								Rules: []gatewayv1.HTTPRouteRule{
									{
										BackendRefs: []gatewayv1.HTTPBackendRef{
											{
												BackendRef: gatewayv1.BackendRef{
													BackendObjectReference: gatewayv1.BackendObjectReference{
														Name:      "secret-svc",
														Namespace: (*gatewayv1.Namespace)(strPtr("prod")),
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			wantReason: "CrossNamespaceDenied",
		},
		{
			name: "safe hardening securityContext passes",
			preview: basePreview(&previewv1alpha1.ServiceManifestOverride{
				PodSpecPatch: rawPatch(map[string]any{
					"securityContext": map[string]any{"runAsNonRoot": true, "runAsUser": 1000},
					"containers": []map[string]any{
						{
							"name": "api",
							"args": []string{"--serve"},
							"securityContext": map[string]any{
								"allowPrivilegeEscalation": false,
								"readOnlyRootFilesystem":   true,
								"capabilities":             map[string]any{"drop": []string{"ALL"}, "add": []string{"NET_BIND_SERVICE"}},
							},
						},
					},
				}),
			}),
			wantReason: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(scheme)
			if tc.policy != nil {
				builder = builder.WithObjects(tc.policy)
			}
			c := builder.Build()
			pol := &PolicyConfig{AllowedImageRegistries: []string{"ghcr.io/org/"}}
			reason, err := pol.Validate(ctx, c, tc.preview)
			if tc.wantReason == "" {
				if err != nil {
					t.Fatalf("expected pass, got reason=%q err=%v", reason, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected failure reason=%q, got nil error", tc.wantReason)
			}
			if reason != tc.wantReason {
				t.Fatalf("expected reason=%q, got reason=%q (err=%v)", tc.wantReason, reason, err)
			}
		})
	}
}
