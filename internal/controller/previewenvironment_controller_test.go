package controller

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
	"github.com/preview-op/preview-env-operator/internal/redis"
)

type noopFlusher struct {
	flushed []int32
}

func (n *noopFlusher) FlushDB(_ context.Context, _ string, dbIndex int32) error {
	n.flushed = append(n.flushed, dbIndex)
	return nil
}

func buildTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := batchv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := gatewayv1.Install(s); err != nil {
		t.Fatal(err)
	}
	if err := previewv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestReconciler_FullProvisionAndTeardownLifecycle(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	replicas := int32(2)
	baselineDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api-service", Namespace: "staging"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api-service"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api-service"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "api", Image: "ghcr.io/org/api-service:staging"},
					},
				},
			},
		},
	}
	baselineSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api-service", Namespace: "staging"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "api-service"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080)}},
		},
	}
	port80 := gatewayv1.PortNumber(80)
	baselineRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "api-service-route", Namespace: "staging"},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{
				ParentRefs: []gatewayv1.ParentReference{{Name: "staging-gateway"}},
			},
			Hostnames: []gatewayv1.Hostname{"staging.example.com"},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					BackendRefs: []gatewayv1.HTTPBackendRef{
						{
							BackendRef: gatewayv1.BackendRef{
								BackendObjectReference: gatewayv1.BackendObjectReference{
									Name: "api-service",
									Port: &port80,
								},
							},
						},
					},
				},
			},
		},
	}

	pgEnabled := true
	redisEnabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pr-42",
			Namespace:         "staging",
			CreationTimestamp: metav1.NewTime(now),
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			TargetService: "api-service",
			Image:         "ghcr.io/org/api-service:pr-42",
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:         previewv1alpha1.RoutingModeBoth,
				BaseDomain:   "staging.example.com",
				HTTPRouteRef: "api-service-route",
			},
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:    &pgEnabled,
				Mode:       previewv1alpha1.PostgresModeReflink,
				ClusterRef: "staging-pg",
			},
			Redis: &previewv1alpha1.RedisSpec{
				Enabled:    &redisEnabled,
				ServiceRef: "staging-redis",
			},
			TTL: "24h",
			EnvOverrides: []previewv1alpha1.EnvVarOverride{
				{Name: "FEATURE_FLAG", Value: "true"},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}, &batchv1.Job{}).
		WithObjects(baselineDeploy, baselineSvc, baselineRoute, preview).
		Build()

	flusher := &noopFlusher{}
	reconciler := &PreviewEnvironmentReconciler{
		Client:         c,
		Scheme:         scheme,
		RedisAllocator: &redis.Allocator{Flusher: flusher},
		Now:            func() time.Time { return now },
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "pr-42"}}

	// Step 1: Attaches finalizer.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 1 (finalizer): %v", err)
	}

	// Step 2: Creates Postgres reflink Job and requeues.
	res, err := reconciler.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("reconcile 2 (pg job): %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatalf("expected requeue while waiting for Postgres job")
	}

	// Mark PG create job succeeded.
	pgJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-create-pr-42"}, pgJob); err != nil {
		t.Fatalf("get pg create job: %v", err)
	}
	pgJob.Status.Succeeded = 1
	if err := c.Status().Update(ctx, pgJob); err != nil {
		t.Fatalf("update pg create job status: %v", err)
	}

	// Step 3: Allocates Redis, creates Secret, Deployment, Service, patches HTTPRoute, creates subdomain HTTPRoute.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 3 (workload + routing): %v", err)
	}

	// Verify cloned Deployment has swapped image and replicas=1.
	prevDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-service-pr-42"}, prevDeploy); err != nil {
		t.Fatalf("get preview deployment: %v", err)
	}
	if *prevDeploy.Spec.Replicas != 1 {
		t.Fatalf("expected replicas=1, got %d", *prevDeploy.Spec.Replicas)
	}
	if prevDeploy.Spec.Template.Spec.Containers[0].Image != "ghcr.io/org/api-service:pr-42" {
		t.Fatalf("unexpected image: %s", prevDeploy.Spec.Template.Spec.Containers[0].Image)
	}

	// Mark preview Deployment ready.
	prevDeploy.Status.AvailableReplicas = 1
	if err := c.Status().Update(ctx, prevDeploy); err != nil {
		t.Fatalf("update preview deployment status: %v", err)
	}

	// Step 4: Transitions PreviewEnvironment to Ready.
	res, err = reconciler.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("reconcile 4 (ready): %v", err)
	}
	if res.RequeueAfter != 24*time.Hour {
		t.Fatalf("expected 24h TTL requeue, got %v", res.RequeueAfter)
	}

	updatedPreview := &previewv1alpha1.PreviewEnvironment{}
	if err := c.Get(ctx, req.NamespacedName, updatedPreview); err != nil {
		t.Fatalf("get updated preview: %v", err)
	}
	if updatedPreview.Status.Phase != previewv1alpha1.PhaseReady {
		t.Fatalf("expected Ready phase, got %s", updatedPreview.Status.Phase)
	}
	if updatedPreview.Status.PreviewURL != "https://pr-42.staging.example.com" {
		t.Fatalf("unexpected previewUrl: %s", updatedPreview.Status.PreviewURL)
	}
	if updatedPreview.Status.RoutingHeader != "x-preview-id: pr-42" {
		t.Fatalf("unexpected routingHeader: %s", updatedPreview.Status.RoutingHeader)
	}
	if updatedPreview.Status.PostgresDatabase != "prev_pr_42" {
		t.Fatalf("unexpected postgresDatabase: %s", updatedPreview.Status.PostgresDatabase)
	}
	if updatedPreview.Status.RedisDbIndex == nil || *updatedPreview.Status.RedisDbIndex != 1 {
		t.Fatalf("unexpected redisDbIndex: %v", updatedPreview.Status.RedisDbIndex)
	}

	// Verify baseline HTTPRoute has preview rule prepended and fallback intact.
	patchedRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-service-route"}, patchedRoute); err != nil {
		t.Fatalf("get patched HTTPRoute: %v", err)
	}
	if len(patchedRoute.Spec.Rules) != 2 {
		t.Fatalf("expected 2 HTTPRoute rules, got %d", len(patchedRoute.Spec.Rules))
	}
	if string(patchedRoute.Spec.Rules[0].BackendRefs[0].Name) != "api-service-pr-42" {
		t.Fatalf("expected first rule to target api-service-pr-42")
	}
	if string(patchedRoute.Spec.Rules[1].BackendRefs[0].Name) != "api-service" {
		t.Fatalf("expected fallback rule to remain api-service")
	}

	// Verify subdomain HTTPRoute exists.
	subRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-service-route-pr-42"}, subRoute); err != nil {
		t.Fatalf("get subdomain HTTPRoute: %v", err)
	}

	// Step 5: Simulate TTL expiration -> triggers deletion.
	reconciler.Now = func() time.Time { return now.Add(25 * time.Hour) }
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 5 (ttl expiry): %v", err)
	}

	// Step 6: Run finalizer teardown (creates PG drop job).
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 6 (teardown start): %v", err)
	}
	dropJob := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-pg-drop-pr-42"}, dropJob); err != nil {
		t.Fatalf("get pg drop job: %v", err)
	}
	dropJob.Status.Succeeded = 1
	_ = c.Status().Update(ctx, dropJob)

	// Step 7: Complete teardown (flushes Redis, removes finalizer, object disappears).
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 7 (teardown complete): %v", err)
	}

	if err := c.Get(ctx, req.NamespacedName, &previewv1alpha1.PreviewEnvironment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected PreviewEnvironment to be deleted, err=%v", err)
	}
	if len(flusher.flushed) != 1 || flusher.flushed[0] != 1 {
		t.Fatalf("expected Redis FLUSHDB on index 1, got %v", flusher.flushed)
	}

	// Verify HTTPRoute was restored to only the baseline fallback rule.
	restoredRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "api-service-route"}, restoredRoute); err != nil {
		t.Fatalf("get restored HTTPRoute: %v", err)
	}
	if len(restoredRoute.Spec.Rules) != 1 || string(restoredRoute.Spec.Rules[0].BackendRefs[0].Name) != "api-service" {
		t.Fatalf("expected HTTPRoute restored to baseline rule, got %+v", restoredRoute.Spec.Rules)
	}
}

func TestReconciler_MultiServicePreview(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)

	mkBaseline := func(name string) (*appsv1.Deployment, *corev1.Service, *gatewayv1.HTTPRoute) {
		replicas := int32(2)
		port80 := gatewayv1.PortNumber(80)
		d := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "reg/" + name + ":staging"}}},
				},
			},
		}
		s := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: corev1.ServiceSpec{
				Selector: map[string]string{"app": name},
				Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080)}},
			},
		}
		r := &gatewayv1.HTTPRoute{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-route", Namespace: "staging"},
			Spec: gatewayv1.HTTPRouteSpec{
				CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "staging-gateway"}}},
				Rules: []gatewayv1.HTTPRouteRule{
					{BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: gatewayv1.ObjectName(name), Port: &port80}}}}},
				},
			},
		}
		return d, s, r
	}

	apiD, apiS, apiR := mkBaseline("api-service")
	webD, webS, webR := mkBaseline("web-app")

	redisEnabled := true
	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mr-77",
			Namespace:         "staging",
			CreationTimestamp: metav1.NewTime(now),
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "api-service", Image: "reg/api-service:mr-77", HTTPRouteRef: "api-service-route"},
				{TargetService: "web-app", Image: "reg/web-app:mr-77", HTTPRouteRef: "web-app-route"},
			},
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:       previewv1alpha1.RoutingModeBoth,
				BaseDomain: "staging.example.com",
			},
			Redis: &previewv1alpha1.RedisSpec{
				Enabled:    &redisEnabled,
				ServiceRef: "staging-redis",
			},
			TTL: "24h",
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(apiD, apiS, apiR, webD, webS, webR, preview).
		Build()

	flusher := &noopFlusher{}
	reconciler := &PreviewEnvironmentReconciler{
		Client:         c,
		Scheme:         scheme,
		RedisAllocator: &redis.Allocator{Flusher: flusher},
		Now:            func() time.Time { return now },
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-77"}}

	// Reconcile 1: finalizer.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	// Reconcile 2: creates both Deployments, Services, HTTPRoutes, and allocates 1 shared Redis DB.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}

	// Mark both preview Deployments ready.
	for _, name := range []string{"api-service-mr-77", "web-app-mr-77"} {
		d := &appsv1.Deployment{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: name}, d); err != nil {
			t.Fatalf("get preview deployment %s: %v", name, err)
		}
		d.Status.AvailableReplicas = 1
		if err := c.Status().Update(ctx, d); err != nil {
			t.Fatalf("update status %s: %v", name, err)
		}
	}

	// Reconcile 3: Ready with 2 services and distinct subdomain URLs.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}

	got := &previewv1alpha1.PreviewEnvironment{}
	if err := c.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatalf("get preview: %v", err)
	}
	if got.Status.Phase != previewv1alpha1.PhaseReady {
		t.Fatalf("expected Ready, got %s", got.Status.Phase)
	}
	if len(got.Status.Services) != 2 {
		t.Fatalf("expected 2 service statuses, got %d", len(got.Status.Services))
	}
	if got.Status.Services[0].PreviewURL != "https://api-service-mr-77.staging.example.com" ||
		got.Status.Services[1].PreviewURL != "https://web-app-mr-77.staging.example.com" {
		t.Fatalf("unexpected service URLs: %+v", got.Status.Services)
	}

	// Delete & teardown cleans up both workloads, both routes, and flushes the shared Redis DB once.
	if err := c.Delete(ctx, got); err != nil {
		t.Fatalf("delete preview: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile delete: %v", err)
	}
	if len(flusher.flushed) != 1 || flusher.flushed[0] != 1 {
		t.Fatalf("expected 1 Redis FLUSHDB on index 1, got %v", flusher.flushed)
	}
	for _, routeName := range []string{"api-service-route", "web-app-route"} {
		r := &gatewayv1.HTTPRoute{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: routeName}, r); err != nil {
			t.Fatalf("get route %s: %v", routeName, err)
		}
		if len(r.Spec.Rules) != 1 {
			t.Fatalf("expected route %s restored to 1 rule, got %d", routeName, len(r.Spec.Rules))
		}
	}
}

func TestReconciler_MultiServiceGAMMAAndEphemeralRedis(t *testing.T) {
	scheme := buildTestScheme(t)
	now := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)

	mkBaseline := func(name string, withRoute bool) (*appsv1.Deployment, *corev1.Service, *gatewayv1.HTTPRoute) {
		replicas := int32(2)
		port80 := gatewayv1.PortNumber(80)
		d := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "reg/" + name + ":staging"}}},
				},
			},
		}
		s := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "staging"},
			Spec: corev1.ServiceSpec{
				Selector: map[string]string{"app": name},
				Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080)}},
			},
		}
		var r *gatewayv1.HTTPRoute
		if withRoute {
			r = &gatewayv1.HTTPRoute{
				ObjectMeta: metav1.ObjectMeta{Name: name + "-route", Namespace: "staging"},
				Spec: gatewayv1.HTTPRouteSpec{
					CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "staging-gateway"}}},
					Rules: []gatewayv1.HTTPRouteRule{
						{BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: gatewayv1.ObjectName(name), Port: &port80}}}}},
					},
				},
			}
		}
		return d, s, r
	}

	apiD, apiS, apiR := mkBaseline("api-service", true)
	billingD, billingS, _ := mkBaseline("billing-service", false)
	workerD, workerS, _ := mkBaseline("worker-service", false)

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mr-88",
			Namespace:         "staging",
			CreationTimestamp: metav1.NewTime(now),
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: "staging",
			Services: []previewv1alpha1.ServiceOverride{
				{TargetService: "api-service", Image: "reg/api-service:mr-88", HTTPRouteRef: "api-service-route"},
				{TargetService: "billing-service", Image: "reg/billing-service:mr-88", MeshRouting: true},
				{TargetService: "worker-service", Image: "reg/worker-service:mr-88"},
			},
			Routing: &previewv1alpha1.RoutingSpec{
				Mode:       previewv1alpha1.RoutingModeBoth,
				BaseDomain: "staging.example.com",
			},
			Redis: &previewv1alpha1.RedisSpec{
				Mode: previewv1alpha1.RedisModeEphemeral,
			},
			TTL: "24h",
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}, &appsv1.Deployment{}).
		WithObjects(apiD, apiS, apiR, billingD, billingS, workerD, workerS, preview).
		Build()

	reconciler := &PreviewEnvironmentReconciler{
		Client: c,
		Scheme: scheme,
		Now:    func() time.Time { return now },
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "staging", Name: "mr-88"}}

	// Step 1: Attaches finalizer.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 1 (finalizer): %v", err)
	}

	// Step 2: Creates ephemeral Redis Deployment + Service and requeues until Redis is ready.
	res, err := reconciler.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("reconcile 2 (ephemeral redis): %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatalf("expected requeue while waiting for ephemeral Redis")
	}

	redisDeploy := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-88"}, redisDeploy); err != nil {
		t.Fatalf("get ephemeral redis deployment: %v", err)
	}
	redisDeploy.Status.AvailableReplicas = 1
	if err := c.Status().Update(ctx, redisDeploy); err != nil {
		t.Fatalf("update ephemeral redis status: %v", err)
	}

	// Step 3: Creates Secret with ephemeral REDIS_URL, all 3 preview workloads, ingress route, and GAMMA mesh route.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 3 (workloads + gamma): %v", err)
	}

	// Verify shared Secret has REDIS_URL pointing to redis-prev-mr-88.
	sec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "prev-mr-88-secrets"}, sec); err != nil {
		t.Fatalf("get preview secret: %v", err)
	}
	redisURL := string(sec.Data["REDIS_URL"])
	if redisURL == "" {
		redisURL = sec.StringData["REDIS_URL"]
	}
	if redisURL != "redis://redis-prev-mr-88:6379/0" {
		t.Fatalf("unexpected REDIS_URL in secret: %q", redisURL)
	}

	// Verify GAMMA mesh HTTPRoute for billing-service.
	meshRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "billing-service-mesh-mr-88"}, meshRoute); err != nil {
		t.Fatalf("get GAMMA mesh HTTPRoute: %v", err)
	}
	if len(meshRoute.Spec.ParentRefs) != 1 ||
		meshRoute.Spec.ParentRefs[0].Kind == nil || *meshRoute.Spec.ParentRefs[0].Kind != "Service" ||
		meshRoute.Spec.ParentRefs[0].Group == nil || *meshRoute.Spec.ParentRefs[0].Group != "" ||
		string(meshRoute.Spec.ParentRefs[0].Name) != "billing-service" {
		t.Fatalf("unexpected GAMMA parentRefs: %+v", meshRoute.Spec.ParentRefs)
	}
	if len(meshRoute.Spec.Rules) != 2 ||
		string(meshRoute.Spec.Rules[0].BackendRefs[0].Name) != "billing-service-mr-88" ||
		string(meshRoute.Spec.Rules[1].BackendRefs[0].Name) != "billing-service" {
		t.Fatalf("unexpected GAMMA rules: %+v", meshRoute.Spec.Rules)
	}
	if len(meshRoute.Spec.Rules[0].Matches) != 1 || len(meshRoute.Spec.Rules[0].Matches[0].Headers) != 1 ||
		string(meshRoute.Spec.Rules[0].Matches[0].Headers[0].Name) != "x-preview-id" ||
		meshRoute.Spec.Rules[0].Matches[0].Headers[0].Value != "mr-88" {
		t.Fatalf("unexpected GAMMA header match: %+v", meshRoute.Spec.Rules[0].Matches)
	}

	// Mark all 3 preview Deployments ready.
	for _, name := range []string{"api-service-mr-88", "billing-service-mr-88", "worker-service-mr-88"} {
		d := &appsv1.Deployment{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: name}, d); err != nil {
			t.Fatalf("get preview deployment %s: %v", name, err)
		}
		d.Status.AvailableReplicas = 1
		if err := c.Status().Update(ctx, d); err != nil {
			t.Fatalf("update status %s: %v", name, err)
		}
	}

	// Step 4: Transitions to Ready.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 4 (ready): %v", err)
	}

	got := &previewv1alpha1.PreviewEnvironment{}
	if err := c.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatalf("get preview: %v", err)
	}
	if got.Status.Phase != previewv1alpha1.PhaseReady {
		t.Fatalf("expected Ready, got %s", got.Status.Phase)
	}
	if got.Status.RedisService != "redis-prev-mr-88" || got.Status.RedisDbIndex != nil {
		t.Fatalf("unexpected redis status: service=%q dbIndex=%v", got.Status.RedisService, got.Status.RedisDbIndex)
	}
	if got.Status.PreviewURL != "https://api-service-mr-88.staging.example.com" {
		t.Fatalf("unexpected primary previewUrl: %s", got.Status.PreviewURL)
	}
	if len(got.Status.Services) != 3 || got.Status.Services[1].MeshRouteName != "billing-service-mesh-mr-88" {
		t.Fatalf("unexpected service statuses: %+v", got.Status.Services)
	}

	// Step 5: Delete & teardown cleans up GAMMA mesh route, ingress route, workloads, and ephemeral Redis.
	if err := c.Delete(ctx, got); err != nil {
		t.Fatalf("delete preview: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile delete: %v", err)
	}

	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "billing-service-mesh-mr-88"}, &gatewayv1.HTTPRoute{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected GAMMA mesh HTTPRoute deleted, err=%v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-88"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral Redis Deployment deleted, err=%v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "staging", Name: "redis-prev-mr-88"}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ephemeral Redis Service deleted, err=%v", err)
	}
}
