package controller

import (
	"context"
	"fmt"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
	"github.com/preview-op/preview-env-operator/internal/postgres"
	"github.com/preview-op/preview-env-operator/internal/redis"
)

const (
	FinalizerName       = "preview.dev/finalizer"
	requeueProvisioning = 3 * time.Second
)

// PreviewEnvironmentReconciler reconciles a PreviewEnvironment object.
type PreviewEnvironmentReconciler struct {
	client.Client
	Scheme         *runtime.Scheme
	RedisAllocator *redis.Allocator
	EphemeralRedis *redis.EphemeralProvisioner
	Now            func() time.Time
}

func (r *PreviewEnvironmentReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now().UTC()
}

func (r *PreviewEnvironmentReconciler) redisAllocator() *redis.Allocator {
	if r.RedisAllocator != nil {
		return r.RedisAllocator
	}
	return redis.NewAllocator()
}

func (r *PreviewEnvironmentReconciler) ephemeralRedis() *redis.EphemeralProvisioner {
	if r.EphemeralRedis != nil {
		return r.EphemeralRedis
	}
	return redis.NewEphemeralProvisioner()
}

// Reconcile drives the PreviewEnvironment lifecycle (provisioning, TTL expiration, and finalizer teardown).
func (r *PreviewEnvironmentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	preview := &previewv1alpha1.PreviewEnvironment{}
	if err := r.Get(ctx, req.NamespacedName, preview); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// 1. Handle deletion / finalizer teardown.
	if !preview.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, preview)
	}

	// 2. Attach finalizer immediately.
	if !controllerutil.ContainsFinalizer(preview, FinalizerName) {
		controllerutil.AddFinalizer(preview, FinalizerName)
		if err := r.Update(ctx, preview); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	// 3. Evaluate TTL expiration.
	expiresAt, expired, remaining, err := EvaluateTTL(preview, r.now())
	if err != nil {
		return r.failPreview(ctx, preview, "InvalidTTL", err.Error())
	}
	preview.Status.ExpiresAt = expiresAt.UTC().Format(time.RFC3339)

	if expired {
		logger.Info("PreviewEnvironment TTL expired, initiating deletion", "name", preview.Name, "expiresAt", preview.Status.ExpiresAt)
		if err := r.Delete(ctx, preview); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	// 4. Validate target service(s) and their baseline Deployments and Services.
	services := preview.EffectiveServices()
	if len(services) == 0 {
		return r.failPreview(ctx, preview, "InvalidSpec", "at least one service must be specified via spec.targetService or spec.services")
	}

	ns := preview.Spec.BaseNamespace
	baselineDeploys := make(map[string]*appsv1.Deployment, len(services))
	baselineSvcs := make(map[string]*corev1.Service, len(services))
	for _, svc := range services {
		if svc.TargetService == "" || svc.Image == "" {
			return r.failPreview(ctx, preview, "InvalidSpec", "each service entry requires targetService and image")
		}
		d := &appsv1.Deployment{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.TargetService}, d); err != nil {
			return r.failPreview(ctx, preview, "BaselineNotFound", fmt.Sprintf("baseline Deployment %s/%s: %v", ns, svc.TargetService, err))
		}
		s := &corev1.Service{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.TargetService}, s); err != nil {
			return r.failPreview(ctx, preview, "BaselineNotFound", fmt.Sprintf("baseline Service %s/%s: %v", ns, svc.TargetService, err))
		}
		baselineDeploys[svc.TargetService] = d
		baselineSvcs[svc.TargetService] = s
	}
	setCondition(preview, "BaselineValid", "True", "Validated", fmt.Sprintf("Validated %d baseline service(s)", len(services)))

	if preview.Status.Phase == "" || preview.Status.Phase == previewv1alpha1.PhasePending {
		preview.Status.Phase = previewv1alpha1.PhaseProvisioning
	}

	secretData := map[string]string{}
	var secretEnvKeys []string

	// 5. Provision shared Postgres branch if enabled.
	if preview.Spec.Postgres.IsEnabled() {
		prov := postgres.NewProvisioner(preview.Spec.Postgres.Mode)
		pgRes, pgErr := prov.Provision(ctx, r.Client, preview)
		if pgErr != nil {
			setCondition(preview, "PostgresReady", "False", "ProvisionFailed", pgErr.Error())
			return r.failPreview(ctx, preview, "PostgresError", pgErr.Error())
		}
		preview.Status.PostgresDatabase = pgRes.DatabaseName
		if !pgRes.Ready {
			setCondition(preview, "PostgresReady", "False", "Provisioning", pgRes.Message)
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
		setCondition(preview, "PostgresReady", "True", "Ready", pgRes.Message)
		secretData[pgRes.EnvVarName] = pgRes.ConnectionURL
		secretEnvKeys = append(secretEnvKeys, pgRes.EnvVarName)
	}

	// 6. Provision shared Redis (ephemeral pod or logical DB lease) if enabled.
	if preview.Spec.Redis.IsEnabled() {
		if preview.Spec.Redis.EffectiveMode() == previewv1alpha1.RedisModeEphemeral {
			epRes, redisErr := r.ephemeralRedis().Provision(ctx, r.Client, preview)
			if redisErr != nil {
				setCondition(preview, "RedisReady", "False", "ProvisionFailed", redisErr.Error())
				return r.failPreview(ctx, preview, "RedisError", redisErr.Error())
			}
			preview.Status.RedisService = epRes.ServiceName
			preview.Status.RedisDbIndex = nil
			if !epRes.Ready {
				setCondition(preview, "RedisReady", "False", "Provisioning", epRes.Message)
				_ = r.Status().Update(ctx, preview)
				return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
			}
			setCondition(preview, "RedisReady", "True", "Ready", epRes.Message)
			secretData[epRes.EnvVarName] = epRes.URL
			secretEnvKeys = append(secretEnvKeys, epRes.EnvVarName)
		} else {
			alloc, redisErr := r.redisAllocator().Allocate(ctx, r.Client, preview)
			if redisErr != nil {
				setCondition(preview, "RedisReady", "False", "AllocationFailed", redisErr.Error())
				return r.failPreview(ctx, preview, "RedisError", redisErr.Error())
			}
			idx := alloc.DBIndex
			preview.Status.RedisDbIndex = &idx
			preview.Status.RedisService = ""
			setCondition(preview, "RedisReady", "True", "Allocated", fmt.Sprintf("Allocated Redis logical DB %d", idx))
			secretData[alloc.EnvVarName] = alloc.URL
			secretEnvKeys = append(secretEnvKeys, alloc.EnvVarName)
		}
	}

	sort.Strings(secretEnvKeys)

	// 7. Reconcile shared per-preview Secret.
	if len(secretData) > 0 {
		if err := reconcileSecret(ctx, r.Client, preview, secretData); err != nil {
			return ctrl.Result{}, fmt.Errorf("reconcile secret: %w", err)
		}
	}

	// 8. Reconcile each swapped service's Deployment, Service, and Gateway API HTTPRoute.
	multiService := len(services) > 1
	allReady := true
	svcStatuses := make([]previewv1alpha1.ServiceStatus, 0, len(services))

	primaryURLSet := false
	for i, svc := range services {
		ready, err := reconcileDeployment(ctx, r.Client, preview, svc, baselineDeploys[svc.TargetService], secretEnvKeys)
		if err != nil {
			setCondition(preview, "WorkloadReady", "False", "ReconcileFailed", err.Error())
			return r.failPreview(ctx, preview, "WorkloadError", err.Error())
		}
		if err := reconcileService(ctx, r.Client, preview, svc, baselineSvcs[svc.TargetService]); err != nil {
			setCondition(preview, "WorkloadReady", "False", "ServiceFailed", err.Error())
			return r.failPreview(ctx, preview, "ServiceError", err.Error())
		}

		routingInfo, err := reconcileServiceRouting(ctx, r.Client, preview, svc, baselineSvcs[svc.TargetService], multiService)
		if err != nil {
			setCondition(preview, "RoutingReady", "False", "PatchFailed", err.Error())
			return r.failPreview(ctx, preview, "RoutingError", err.Error())
		}

		if i == 0 {
			preview.Status.RoutingHeader = routingInfo.RoutingHeader
			preview.Status.PreviewURL = routingInfo.PreviewURL
		}
		if !primaryURLSet && effectiveHTTPRouteRef(preview, svc) != "" {
			preview.Status.PreviewURL = routingInfo.PreviewURL
			primaryURLSet = true
		}
		if !ready {
			allReady = false
		}
		svcStatuses = append(svcStatuses, previewv1alpha1.ServiceStatus{
			TargetService: svc.TargetService,
			WorkloadName:  preview.WorkloadNameFor(svc.TargetService),
			Image:         svc.Image,
			Ready:         ready,
			PreviewURL:    routingInfo.PreviewURL,
			MeshRouteName: routingInfo.MeshRouteName,
		})
	}

	preview.Status.Services = svcStatuses
	setCondition(preview, "RoutingReady", "True", "Patched", fmt.Sprintf("Gateway API routing configured for %d service(s)", len(services)))

	// 9. Update Status & requeue for TTL expiration.
	if !allReady {
		preview.Status.Phase = previewv1alpha1.PhaseProvisioning
		setCondition(preview, "WorkloadReady", "False", "WaitingForPods", "Waiting for all preview pods to become ready")
		if err := r.Status().Update(ctx, preview); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
	}

	preview.Status.Phase = previewv1alpha1.PhaseReady
	setCondition(preview, "WorkloadReady", "True", "Ready", fmt.Sprintf("All %d preview Deployment(s) available", len(services)))
	if err := r.Status().Update(ctx, preview); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: remaining}, nil
}

func (r *PreviewEnvironmentReconciler) reconcileDelete(ctx context.Context, preview *previewv1alpha1.PreviewEnvironment) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(preview, FinalizerName) {
		return ctrl.Result{}, nil
	}

	if preview.Status.Phase != previewv1alpha1.PhaseTerminating {
		preview.Status.Phase = previewv1alpha1.PhaseTerminating
		_ = r.Status().Update(ctx, preview)
	}

	// 1. Remove injected HTTPRoute rules & subdomain routes.
	if err := cleanupRouting(ctx, r.Client, preview); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup routing: %w", err)
	}

	// 2. Delete all preview Deployments, Services, and Secret.
	if err := cleanupWorkloads(ctx, r.Client, preview); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup workloads: %w", err)
	}

	// 3. Clean up Postgres.
	if preview.Spec.Postgres.IsEnabled() {
		prov := postgres.NewProvisioner(preview.Spec.Postgres.Mode)
		done, err := prov.Teardown(ctx, r.Client, preview)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup postgres: %w", err)
		}
		if !done {
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
	}

	// 4. Clean up Redis (ephemeral Deployment/Service or SELECT + FLUSHDB + release lease).
	if preview.Spec.Redis.IsEnabled() {
		if preview.Spec.Redis.EffectiveMode() == previewv1alpha1.RedisModeEphemeral {
			if err := r.ephemeralRedis().Teardown(ctx, r.Client, preview); err != nil {
				return ctrl.Result{}, fmt.Errorf("cleanup ephemeral redis: %w", err)
			}
		} else {
			if err := r.redisAllocator().Release(ctx, r.Client, preview); err != nil {
				return ctrl.Result{}, fmt.Errorf("cleanup redis: %w", err)
			}
		}
	}

	// 5. Remove finalizer.
	controllerutil.RemoveFinalizer(preview, FinalizerName)
	if err := r.Update(ctx, preview); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *PreviewEnvironmentReconciler) failPreview(ctx context.Context, preview *previewv1alpha1.PreviewEnvironment, reason, message string) (ctrl.Result, error) {
	preview.Status.Phase = previewv1alpha1.PhaseFailed
	setCondition(preview, "Ready", "False", reason, message)
	_ = r.Status().Update(ctx, preview)
	return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
}

func setCondition(preview *previewv1alpha1.PreviewEnvironment, condType, status, reason, message string) {
	now := metav1.Now()
	for i := range preview.Status.Conditions {
		if preview.Status.Conditions[i].Type == condType {
			preview.Status.Conditions[i].Status = status
			preview.Status.Conditions[i].Reason = reason
			preview.Status.Conditions[i].Message = message
			preview.Status.Conditions[i].LastTransitionTime = now
			return
		}
	}
	preview.Status.Conditions = append(preview.Status.Conditions, previewv1alpha1.PreviewCondition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: now,
	})
}

// SetupWithManager registers the controller with the controller-runtime Manager.
func (r *PreviewEnvironmentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&previewv1alpha1.PreviewEnvironment{}).
		Complete(r)
}
