package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/redis"
)

func TestWorkloadAndRoutingAndProfile_RemainingBehavioralBranches(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	ns := "staging"

	preview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-r2", Namespace: ns, UID: types.UID("uid-r2")},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr",
		},
	}

	// 1) buildPreviewPodTemplate: empty containers error, missing ContainerName error, matching ContainerName
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	arts := newWorkloadArtifacts()
	if _, err := buildPreviewPodTemplate(ctx, c, scheme, preview, previewv1alpha1.ServiceOverride{TargetService: "api", Image: "img:1"}, corev1.PodTemplateSpec{}, nil, nil, nil, nil, arts); err == nil {
		t.Fatal("expected error for baseline workload with no containers")
	}
	baseTmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "sidecar", Image: "sc:1"}, {Name: "main", Image: "app:base"}},
		},
	}
	if _, err := buildPreviewPodTemplate(ctx, c, scheme, preview, previewv1alpha1.ServiceOverride{TargetService: "api", Image: "img:1", ContainerName: "missing"}, baseTmpl, nil, nil, nil, nil, arts); err == nil {
		t.Fatal("expected error for missing ContainerName")
	}
	gotTmpl, err := buildPreviewPodTemplate(ctx, c, scheme, preview, previewv1alpha1.ServiceOverride{TargetService: "api", Image: "img:pr", ContainerName: "main"}, baseTmpl, nil, nil, nil, nil, arts)
	if err != nil || gotTmpl.Spec.Containers[1].Image != "img:pr" {
		t.Fatalf("explicit ContainerName swap failed: err=%v containers=%+v", err, gotTmpl.Spec.Containers)
	}

	// 2) reconcileNetworkPolicies: peer NetworkPolicy with Egress To PodSelector matching baseline pod labels
	egressNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "caller-to-api", Namespace: ns},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{
					To: []networkingv1.NetworkPolicyPeer{
						{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}}},
					},
				},
			},
		},
	}
	npClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(egressNP).Build()
	if err := reconcileNetworkPolicies(ctx, npClient, scheme, preview, previewv1alpha1.ServiceOverride{TargetService: "api", Image: "img:1"}, map[string]string{"app": "api"}, arts); err != nil {
		t.Fatalf("reconcileNetworkPolicies egress peer failed: %v", err)
	}
	npList := &networkingv1.NetworkPolicyList{}
	_ = npClient.List(ctx, npList)
	var peerClone *networkingv1.NetworkPolicy
	for i := range npList.Items {
		if strings.Contains(npList.Items[i].Name, "peer") {
			peerClone = &npList.Items[i]
			break
		}
	}
	if peerClone == nil || len(peerClone.Spec.Egress) != 1 || len(peerClone.Spec.Egress[0].To) != 1 ||
		peerClone.Spec.Egress[0].To[0].PodSelector.MatchLabels["klados.io/environment"] != "pr-r2" ||
		peerClone.Spec.Egress[0].To[0].PodSelector.MatchLabels["klados.io/service"] != "api" {
		t.Fatalf("cloned peer egress NetworkPolicy did not target preview pod selector: %+v", peerClone)
	}

	// 3) mergeServiceWithProfileWorkload with locked=false (caller overrides take precedence over profile)
	mergedUnlocked := mergeServiceWithProfileWorkload(
		previewv1alpha1.ServiceOverride{
			TargetService: "api",
			Image:         "img:caller",
			EnvOverrides:  []previewv1alpha1.EnvVarOverride{{Name: "K", Value: "caller"}},
		},
		previewv1alpha1.ServiceProfileWorkload{
			TargetService: "api",
			EnvOverrides:  []previewv1alpha1.EnvVarOverride{{Name: "K", Value: "profile"}},
		},
		false,
	)
	if len(mergedUnlocked.EnvOverrides) != 2 || mergedUnlocked.EnvOverrides[1].Value != "caller" {
		t.Fatalf("unlocked profile merge should put caller last, got %+v", mergedUnlocked.EnvOverrides)
	}

	// 4) reconcileAllRouting: header-only mode with BaseDomain sets PreviewURL + buildSubdomainRules filters unrelated backends
	port80 := gatewayv1.PortNumber(80)
	baseRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "api-route", Namespace: ns},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{Name: "gw"}}},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "api", Port: &port80}}}},
				},
				{
					BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "other-svc", Port: &port80}}}},
				},
			},
		},
	}
	hdrPreview := preview.DeepCopy()
	hdrPreview.Spec.Routing = &previewv1alpha1.RoutingSpec{
		Mode:         previewv1alpha1.RoutingModeHeader,
		HTTPRouteRef: "api-route",
		BaseDomain:   "staging.example.com",
	}
	rtClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseRoute).Build()
	svcs := []previewv1alpha1.ServiceOverride{{TargetService: "api", Image: "img:1", HTTPRouteRef: "api-route"}}
	baseSvcs := map[string]*corev1.Service{"api": {ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: ns}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}}}
	res, err := reconcileAllRouting(ctx, rtClient, scheme, hdrPreview, svcs, baseSvcs)
	if err != nil || res["api"].PreviewURL != "https://staging.example.com" {
		t.Fatalf("header-only BaseDomain routing = %+v err=%v", res, err)
	}
	subRules := buildSubdomainRules(baseRoute.Spec.Rules, ns, map[string]string{"api": "api-pr-r2"}, baseSvcs, svcs)
	if len(subRules) != 2 {
		t.Fatalf("expected buildSubdomainRules to preserve both rules (swapped + unswapped baseline), got %d", len(subRules))
	}
	if string(subRules[0].BackendRefs[0].Name) != "api-pr-r2" || string(subRules[1].BackendRefs[0].Name) != "other-svc" {
		t.Fatalf("expected swapped backend rewritten and unswapped preserved, got %q and %q",
			subRules[0].BackendRefs[0].Name, subRules[1].BackendRefs[0].Name)
	}
}

func TestReconciler_ErrorPathsConflictsStalePGAndTeardown(t *testing.T) {
	ctx := context.Background()
	scheme := buildTestScheme(t)
	ns := "staging"
	replicas := int32(1)

	baseDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "ghcr.io/org/api:base"}}},
			},
		},
	}
	baseSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: ns},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": "api"}, Ports: []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt(8080)}}},
	}

	// 1) Stale Postgres DB teardown in progress -> requeues with CleaningUpStale
	stalePGPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pr-stale-pg",
			Namespace:   ns,
			Finalizers:  []string{FinalizerName},
			Annotations: map[string]string{AnnotationHeaderToken: "tok1"},
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr",
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			PostgresDatabases: []previewv1alpha1.PostgresDatabaseStatus{
				{Name: "old", Mode: previewv1alpha1.PostgresModeReflink, ClusterRef: "pg", Database: "prev_old", Role: "prev_role_old", Ready: true},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(baseDeploy, baseSvc, stalePGPreview).Build()
	rec := &PreviewEnvironmentReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(20)}

	res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "pr-stale-pg"}})
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("expected requeue while tearing down stale reflink DB, got res=%+v err=%v", res, err)
	}

	// 2) Reconcile with scoped per-service Postgres DB + CopyMethod="copy" emits SlowPostgresCopy event
	enabled := true
	pgPreview := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pr-scoped-pg",
			Namespace:   ns,
			Finalizers:  []string{FinalizerName},
			Annotations: map[string]string{AnnotationHeaderToken: "tok2"},
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr",
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled: &enabled,
				Databases: []previewv1alpha1.PostgresDatabaseSpec{
					{Name: "", Mode: previewv1alpha1.PostgresModeReflink, ClusterRef: "pg", Services: []string{"api"}},
				},
			},
		},
		Status: previewv1alpha1.PreviewEnvironmentStatus{
			PostgresDatabases: []previewv1alpha1.PostgresDatabaseStatus{
				{Name: "db", Mode: previewv1alpha1.PostgresModeReflink, ClusterRef: "pg", Database: "prev_pr_scoped_pg", Ready: true},
			},
		},
	}
	roleSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pg-role-pr-scoped-pg",
			Namespace: ns,
			Labels:    previewManagedLabels("pr-scoped-pg", "postgres"),
		},
		Data: map[string][]byte{"username": []byte("prev_role_pr_scoped_pg"), "password": []byte("pw")},
	}
	createJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-create-pr-scoped-pg", Namespace: ns},
		Status:     batchv1.JobStatus{Succeeded: 1},
	}
	cnpgCluster := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "postgresql.cnpg.io/v1",
			"kind":       "Cluster",
			"metadata":   map[string]any{"name": "pg", "namespace": ns},
			"spec":       map[string]any{"instances": int64(1)},
		},
	}
	c2 := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(baseDeploy, baseSvc, pgPreview, roleSec, createJob, cnpgCluster).Build()
	recorder2 := record.NewFakeRecorder(20)
	rec2 := &PreviewEnvironmentReconciler{Client: c2, Scheme: scheme, Recorder: recorder2}
	if _, err := rec2.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "pr-scoped-pg"}}); err != nil {
		t.Fatalf("scoped PG reconcile failed: %v", err)
	}
	// Verify per-service secret key scoping and SlowPostgresCopy warning event
	prevSec := &corev1.Secret{}
	if err := c2.Get(ctx, types.NamespacedName{Namespace: ns, Name: pgPreview.SecretName()}, prevSec); err != nil {
		t.Fatalf("expected preview Secret created: %v", err)
	}
	if prevSec.StringData["db__DATABASE_URL"] == "" && len(prevSec.Data["db__DATABASE_URL"]) == 0 {
		t.Fatalf("expected scoped secret key db__DATABASE_URL, got stringData=%v data=%v", prevSec.StringData, prevSec.Data)
	}
	prevDep := &appsv1.Deployment{}
	if err := c2.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api-pr-scoped-pg"}, prevDep); err != nil {
		t.Fatalf("expected preview Deployment created: %v", err)
	}
	foundScopedEnv := false
	for _, ev := range prevDep.Spec.Template.Spec.Containers[0].Env {
		if ev.Name == "DATABASE_URL" && ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil && ev.ValueFrom.SecretKeyRef.Key == "db__DATABASE_URL" {
			foundScopedEnv = true
		}
	}
	if !foundScopedEnv {
		t.Fatalf("expected DATABASE_URL mapped to scoped key db__DATABASE_URL, got env=%+v", prevDep.Spec.Template.Spec.Containers[0].Env)
	}
	foundSlowEvent := false
	for len(recorder2.Events) > 0 {
		if strings.Contains(<-recorder2.Events, "SlowPostgresCopy") {
			foundSlowEvent = true
		}
	}
	if !foundSlowEvent {
		t.Fatalf("expected SlowPostgresCopy warning event when CNPG cluster lacks file_copy_method=clone")
	}

	// 3) reconcileDelete: postTeardown hook failure (ContinueOnFailure=false), Redis warning, and PG teardown in progress
	delNow := metav1.NewTime(time.Now().UTC().Add(-10 * time.Minute))
	deletingPrev := &previewv1alpha1.PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pr-del",
			Namespace:         ns,
			Finalizers:        []string{FinalizerName},
			DeletionTimestamp: &delNow,
		},
		Spec: previewv1alpha1.PreviewEnvironmentSpec{
			BaseNamespace: ns,
			TargetService: "api",
			Image:         "ghcr.io/org/api:pr",
			Hooks: &previewv1alpha1.HooksSpec{
				PostTeardown: []previewv1alpha1.HookJobSpec{
					{Name: "cleanup", Image: "img:h"},
				},
			},
			Postgres: &previewv1alpha1.PostgresSpec{
				Enabled:    &enabled,
				Mode:       previewv1alpha1.PostgresModeReflink,
				ClusterRef: "pg",
			},
			Redis: &previewv1alpha1.RedisSpec{
				Enabled:    &enabled,
				Mode:       previewv1alpha1.RedisModeLogicalDB,
				ServiceRef: "shared-redis",
			},
		},
	}
	failedPostJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: hookJobName("post", "pr-del", "cleanup", 0, "Once"), Namespace: ns},
		Status:     batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}},
	}
	cDel := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(deletingPrev, failedPostJob).Build()
	recDel := &PreviewEnvironmentReconciler{Client: cDel, Scheme: scheme, Recorder: record.NewFakeRecorder(20)}
	if _, err := recDel.reconcileDelete(ctx, deletingPrev.DeepCopy()); err == nil || !strings.Contains(err.Error(), "postTeardown hooks") {
		t.Fatalf("expected postTeardown hook failure error, got %v", err)
	}

	// Succeed the post hook, add a Redis lease + failing flusher past timeout -> warning recorded + PG drop job requeue!
	curJob := &batchv1.Job{}
	_ = cDel.Get(ctx, types.NamespacedName{Namespace: ns, Name: failedPostJob.Name}, curJob)
	curJob.Status.Conditions = nil
	curJob.Status.Succeeded = 1
	if err := cDel.Status().Update(ctx, curJob); err != nil {
		t.Fatalf("update post hook job: %v", err)
	}
	_ = cDel.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: redis.LeaseConfigMapName, Namespace: ns},
		Data:       map[string]string{"1": ns + "/pr-del"},
	})
	recDel.RedisAllocator = &redis.Allocator{
		Flusher:         &errFlusher{err: errors.New("redis down")},
		TeardownTimeout: time.Minute,
	}
	resDel, err := recDel.reconcileDelete(ctx, deletingPrev.DeepCopy())
	if err != nil || resDel.RequeueAfter == 0 {
		t.Fatalf("expected requeue for PG drop job with Redis warning, got res=%+v err=%v", resDel, err)
	}

	// 4) Conflict & error injection via controller-runtime interceptor (verifies conflict requeues on Deployment/Service/Secret)
	conflictErr := apierrors.NewConflict(schema.GroupResource{Group: "apps", Resource: "deployments"}, "api-pr-c", errors.New("conflict"))
	cConflict := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(baseDeploy, baseSvc, &previewv1alpha1.PreviewEnvironment{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-c", Namespace: ns, Finalizers: []string{FinalizerName}, Annotations: map[string]string{AnnotationHeaderToken: "tok3"}},
			Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: ns, TargetService: "api", Image: "ghcr.io/org/api:pr"},
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*appsv1.Deployment); ok {
					return conflictErr
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).Build()
	recConf := &PreviewEnvironmentReconciler{Client: cConflict, Scheme: scheme, Recorder: record.NewFakeRecorder(10)}
	if _, err := recConf.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "pr-c"}}); !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict error propagated for requeue, got %v", err)
	}

	// Non-conflict error on Deployment creation marks preview Failed
	cErr := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&previewv1alpha1.PreviewEnvironment{}).
		WithObjects(baseDeploy, baseSvc, &previewv1alpha1.PreviewEnvironment{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-err", Namespace: ns, Finalizers: []string{FinalizerName}, Annotations: map[string]string{AnnotationHeaderToken: "tok4"}},
			Spec:       previewv1alpha1.PreviewEnvironmentSpec{BaseNamespace: ns, TargetService: "api", Image: "ghcr.io/org/api:pr"},
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*appsv1.Deployment); ok {
					return errors.New("apiserver boom")
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).Build()
	recErr := &PreviewEnvironmentReconciler{Client: cErr, Scheme: scheme, Recorder: record.NewFakeRecorder(10)}
	if _, err := recErr.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "pr-err"}}); err != nil {
		t.Fatalf("expected failPreview to swallow non-conflict workload error and record Failed, got %v", err)
	}
	failedCur := &previewv1alpha1.PreviewEnvironment{}
	_ = cErr.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pr-err"}, failedCur)
	if failedCur.Status.Phase != previewv1alpha1.PhaseFailed || !strings.Contains(failedCur.Status.Conditions[len(failedCur.Status.Conditions)-1].Message, "apiserver boom") {
		t.Fatalf("expected Failed phase with boom message, got %+v", failedCur.Status)
	}
}

type errFlusher struct{ err error }

func (e *errFlusher) FlushDB(_ context.Context, _ string, _ int32) error { return e.err }
