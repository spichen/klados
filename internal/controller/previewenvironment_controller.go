package controller

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/ephemeral"
	"github.com/spichen/klados/internal/eso"
	"github.com/spichen/klados/internal/poddefaults"
	"github.com/spichen/klados/internal/postgres"
	"github.com/spichen/klados/internal/redis"
)

const (
	FinalizerName       = "klados.io/finalizer"
	requeueProvisioning = 3 * time.Second
)

// PreviewEnvironmentReconciler reconciles a PreviewEnvironment object.
type PreviewEnvironmentReconciler struct {
	client.Client
	Scheme            *runtime.Scheme
	Recorder          record.EventRecorder
	RedisAllocator    *redis.Allocator
	EphemeralRedis    *redis.EphemeralProvisioner
	EphemeralServices *ephemeral.Provisioner
	ESOReconciler     *eso.Reconciler
	Policy            *PolicyConfig
	PodDefaults       *poddefaults.Config
	Now               func() time.Time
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
	a := redis.NewAllocator()
	a.Now = r.Now
	return a
}

func (r *PreviewEnvironmentReconciler) ephemeralRedis() *redis.EphemeralProvisioner {
	if r.EphemeralRedis != nil {
		return r.EphemeralRedis
	}
	return &redis.EphemeralProvisioner{
		Scheme:      r.Scheme,
		PodDefaults: r.PodDefaults,
	}
}

func (r *PreviewEnvironmentReconciler) ephemeralServices() *ephemeral.Provisioner {
	if r.EphemeralServices != nil {
		return r.EphemeralServices
	}
	return ephemeral.NewProvisioner(r.Scheme, r.PodDefaults)
}

func (r *PreviewEnvironmentReconciler) esoReconciler() *eso.Reconciler {
	if r.ESOReconciler != nil {
		return r.ESOReconciler
	}
	return eso.NewReconciler(r.Scheme, r.Now)
}

func (r *PreviewEnvironmentReconciler) recordEvent(preview *previewv1alpha1.PreviewEnvironment, eventType, reason, message string) {
	if r.Recorder != nil && preview != nil {
		r.Recorder.Event(preview, eventType, reason, message)
	}
}

// Reconcile drives the PreviewEnvironment lifecycle (profiles, policies, TTL/idle-sleep, Postgres, Redis,
// stateful hooks, workloads, Gateway/GAMMA routing, and finalizer teardown).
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

	// 2. Attach finalizer and (when randomHeaderValue is enabled and headerValue is unset)
	// generate a persistent random routing header token in a single metadata update (S3).
	needsMetaUpdate := false
	if !controllerutil.ContainsFinalizer(preview, FinalizerName) {
		controllerutil.AddFinalizer(preview, FinalizerName)
		needsMetaUpdate = true
	}
	if preview.EffectiveRandomHeaderValue() && (preview.Spec.Routing == nil || preview.Spec.Routing.HeaderValue == "") {
		if preview.Annotations == nil || preview.Annotations[AnnotationHeaderToken] == "" {
			tok, err := generateHeaderToken()
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("generate routing header token: %w", err)
			}
			if preview.Annotations == nil {
				preview.Annotations = map[string]string{}
			}
			preview.Annotations[AnnotationHeaderToken] = tok
			needsMetaUpdate = true
		}
	}
	if needsMetaUpdate {
		if err := r.Update(ctx, preview); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	// 2c. Detect spec generation change -> extend LastDeployedAt (L5) and reset stale phase (L2).
	specChanged := preview.Generation > 0 && preview.Status.ObservedGeneration != preview.Generation
	if specChanged {
		nowTime := metav1.NewTime(r.now())
		if preview.Status.ObservedGeneration > 0 {
			preview.Status.LastDeployedAt = &nowTime
		} else if preview.Status.LastDeployedAt == nil {
			if !preview.CreationTimestamp.IsZero() {
				ts := preview.CreationTimestamp
				preview.Status.LastDeployedAt = &ts
			} else {
				preview.Status.LastDeployedAt = &nowTime
			}
		}
		if preview.Status.Phase == previewv1alpha1.PhaseReady || preview.Status.Phase == previewv1alpha1.PhaseFailed || preview.Status.Phase == previewv1alpha1.PhaseSleeping {
			preview.Status.Phase = previewv1alpha1.PhaseProvisioning
		}
	}

	lastAct := metav1.NewTime(LatestActivityTime(preview, r.now()))
	preview.Status.LastActiveAt = &lastAct

	// 3. Evaluate TTL expiration (measured from latest of creation, last deploy, renewal, or proxy activity - L5).
	expiresAt, expired, remaining, err := EvaluateTTL(preview, r.now())
	if err != nil {
		return r.failPreview(ctx, preview, "InvalidTTL", err.Error())
	}
	preview.Status.ExpiresAt = expiresAt.UTC().Format(time.RFC3339)

	if expired {
		logger.Info("PreviewEnvironment TTL expired, initiating deletion", "name", preview.Name, "expiresAt", preview.Status.ExpiresAt)
		r.recordEvent(preview, corev1.EventTypeNormal, "TTLExpired", fmt.Sprintf("TTL expired at %s; deleting PreviewEnvironment", preview.Status.ExpiresAt))
		if err := r.Delete(ctx, preview); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	// 3b. Evaluate idle scale-to-zero window (spec.idleSleepAfter).
	shouldSleep, untilSleep, idleErr := EvaluateIdleSleep(preview, r.now())
	if idleErr != nil {
		return r.failPreview(ctx, preview, "InvalidIdleSleepAfter", idleErr.Error())
	}

	// 4. Resolve platform-owned ServiceProfiles (expanding logical apps -> workloads, locked overrides, DBs, Redis, hooks).
	resolved, profReason, profErr := resolvePreviewWithProfiles(ctx, r.Client, preview)
	if profErr != nil {
		return r.failPreview(ctx, preview, profReason, profErr.Error())
	}

	// 5. Enforce operator security & quota policies (static flags + KladosClusterPolicy + KladosPolicy CRDs).
	if reason, policyErr := r.Policy.ValidateResolved(ctx, r.Client, preview, resolved); policyErr != nil {
		return r.failPreview(ctx, preview, reason, policyErr.Error())
	}

	// 6. Validate resolved target service(s) and their baseline Deployments/StatefulSets and optional Services (W3, W4, X2).
	services := resolved.Services
	if len(services) == 0 {
		return r.failPreview(ctx, preview, "InvalidSpec", "at least one service must be specified via spec.targetService or spec.services")
	}

	// Build a shallow copy of preview with resolved Postgres/Redis for provisioners.
	effectivePreview := preview.DeepCopy()
	effectivePreview.Spec.Postgres = resolved.Postgres
	effectivePreview.Spec.Redis = resolved.Redis

	ns := preview.Spec.BaseNamespace
	baselineWorkloads := make(map[string]*baselineWorkload, len(services))
	baselineSvcs := make(map[string]*corev1.Service, len(services))
	swappedSvcHosts := make(map[string]string, len(services))

	for _, svc := range services {
		if svc.TargetService == "" {
			return r.failPreview(ctx, preview, "InvalidSpec", "each service entry requires targetService")
		}
		bw, bwErr := fetchBaselineWorkload(ctx, r.Client, ns, svc)
		if bwErr != nil {
			return r.failPreview(ctx, preview, "BaselineNotFound", bwErr.Error())
		}
		if bw.isUnsafeToClone() {
			return r.failPreview(ctx, preview, "ServiceNotCloneable",
				fmt.Sprintf("baseline %s %s/%s is marked unsafe to clone (%s=false or %s=true)",
					bw.Kind, ns, bw.Name, AnnotationCloneable, AnnotationUnsafeToClone))
		}
		baselineWorkloads[svc.TargetService] = bw

		// Baseline Service is optional for worker workloads without HTTPRoute/MeshRouting (W4).
		// For StatefulSets whose governing Service has a different name (e.g. *-headless), fall back to Spec.ServiceName.
		svcName := svc.EffectiveServiceName()
		s := &corev1.Service{}
		svcErr := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: svcName}, s)
		if apierrors.IsNotFound(svcErr) && svc.ServiceName == "" &&
			bw.Kind == previewv1alpha1.WorkloadKindStatefulSet && bw.StatefulSet != nil &&
			bw.StatefulSet.Spec.ServiceName != "" && bw.StatefulSet.Spec.ServiceName != svcName {
			svcName = bw.StatefulSet.Spec.ServiceName
			svcErr = r.Get(ctx, types.NamespacedName{Namespace: ns, Name: svcName}, s)
		}
		if svcErr == nil {
			effectiveSvc := applyServiceManifestOverride(s, svc)
			baselineSvcs[svc.TargetService] = effectiveSvc
			swappedSvcHosts[svcName] = preview.WorkloadNameFor(svc.TargetService)
		} else if !apierrors.IsNotFound(svcErr) {
			return ctrl.Result{}, svcErr
		} else if effectiveSvc := applyServiceManifestOverride(nil, svc); effectiveSvc != nil {
			baselineSvcs[svc.TargetService] = effectiveSvc
			swappedSvcHosts[svcName] = preview.WorkloadNameFor(svc.TargetService)
		} else if svc.MeshRouting || effectiveHTTPRouteRef(preview, svc) != "" {
			return r.failPreview(ctx, preview, "BaselineNotFound", fmt.Sprintf("baseline Service %s/%s required for routing: %v", ns, svcName, svcErr))
		}
	}
	setCondition(preview, "BaselineValid", "True", "Validated", fmt.Sprintf("Validated %d baseline workload(s)", len(services)))

	if preview.Status.Phase == "" || preview.Status.Phase == previewv1alpha1.PhasePending || preview.Status.Phase == previewv1alpha1.PhaseFailed {
		preview.Status.Phase = previewv1alpha1.PhaseProvisioning
	}

	// Secret data holds Postgres, Redis, EphemeralServices, and dynamic preProvision hook outputs.
	secretData := map[string]string{}
	globalSecretEnvs := map[string]string{}
	perSvcSecretEnvs := make(map[string]map[string]string, len(services))
	var primaryPGURL, primaryRedisURL string

	// 7. Tear down stale/removed/mode-changed Postgres databases and provision desired Postgres DBs.
	pgOpts := postgres.Options{
		Scheme:      r.Scheme,
		PodDefaults: r.PodDefaults,
		Now:         r.Now,
	}
	var desiredPGDBs []previewv1alpha1.PostgresDatabaseSpec
	if effectivePreview.Spec.Postgres.IsEnabled() {
		desiredPGDBs = effectivePreview.Spec.Postgres.EffectiveDatabases()
	}
	if len(preview.Status.PostgresDatabases) > 0 {
		staleDone, staleErr := postgres.TeardownStaleDatabasesWithOptions(ctx, r.Client, effectivePreview, preview.Status.PostgresDatabases, desiredPGDBs, pgOpts)
		if staleErr != nil {
			setCondition(preview, "PostgresReady", "False", "TeardownFailed", staleErr.Error())
			return r.failPreview(ctx, preview, "PostgresError", staleErr.Error())
		}
		if !staleDone {
			setCondition(preview, "PostgresReady", "False", "CleaningUpStale", "Tearing down removed or mode-changed Postgres database(s)")
			preview.Status.ObservedGeneration = preview.Generation
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
	}

	if effectivePreview.Spec.Postgres.IsEnabled() {
		pgResults, pgErr := postgres.ProvisionAll(ctx, r.Client, effectivePreview, pgOpts)
		if pgErr != nil {
			if apierrors.IsConflict(pgErr) {
				return ctrl.Result{}, pgErr
			}
			setCondition(preview, "PostgresReady", "False", "ProvisionFailed", pgErr.Error())
			return r.failPreview(ctx, preview, "PostgresError", pgErr.Error())
		}

		allPGReady := true
		var waitingMsg string
		dbStatuses := make([]previewv1alpha1.PostgresDatabaseStatus, 0, len(pgResults))
		for idx, res := range pgResults {
			if idx == 0 {
				preview.Status.PostgresDatabase = res.DatabaseName
				preview.Status.PostgresCopyMethod = res.CopyMethod
				primaryPGURL = res.ConnectionURL
			}
			dbStatuses = append(dbStatuses, previewv1alpha1.PostgresDatabaseStatus{
				Name:       res.LogicalName,
				Mode:       res.Mode,
				ClusterRef: res.ClusterRef,
				Database:   res.DatabaseName,
				Role:       res.RoleName,
				CopyMethod: res.CopyMethod,
				Ready:      res.Ready,
				Message:    res.Message,
			})
			if res.CopyMethod == "copy" {
				r.recordEvent(preview, corev1.EventTypeWarning, "SlowPostgresCopy",
					fmt.Sprintf("CNPG cluster %s does not set file_copy_method=clone; database %s uses full file copy", res.ClusterRef, res.DatabaseName))
			}
			if !res.Ready {
				allPGReady = false
				if waitingMsg == "" {
					waitingMsg = res.Message
				}
				continue
			}

			for envName, val := range res.EnvVars {
				secKey := envName
				if len(res.Services) > 0 {
					prefix := res.LogicalName
					if prefix == "" {
						prefix = fmt.Sprintf("db%d", idx)
					}
					secKey = fmt.Sprintf("%s__%s", prefix, envName)
					secretData[secKey] = val
					for _, targetSvc := range res.Services {
						if perSvcSecretEnvs[targetSvc] == nil {
							perSvcSecretEnvs[targetSvc] = map[string]string{}
						}
						perSvcSecretEnvs[targetSvc][envName] = secKey
					}
				} else {
					secretData[secKey] = val
					globalSecretEnvs[envName] = secKey
				}
			}
		}
		preview.Status.PostgresDatabases = dbStatuses

		if !allPGReady {
			setCondition(preview, "PostgresReady", "False", "Provisioning", waitingMsg)
			preview.Status.ObservedGeneration = preview.Generation
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
		setCondition(preview, "PostgresReady", "True", "Ready", fmt.Sprintf("Provisioned %d Postgres database(s)", len(pgResults)))
	} else {
		preview.Status.PostgresDatabase = ""
		preview.Status.PostgresCopyMethod = ""
		preview.Status.PostgresDatabases = nil
	}

	// 8. Provision Redis (ephemeral default or logical-db) and clean up inactive mode resources (D1..D6, S5, L7).
	if effectivePreview.Spec.Redis.IsEnabled() {
		if effectivePreview.Spec.Redis.EffectiveMode() == previewv1alpha1.RedisModeEphemeral {
			_, _ = r.redisAllocator().ReleaseWithWarning(ctx, r.Client, effectivePreview)

			epRes, redisErr := r.ephemeralRedis().Provision(ctx, r.Client, effectivePreview)
			if redisErr != nil {
				if apierrors.IsConflict(redisErr) {
					return ctrl.Result{}, redisErr
				}
				setCondition(preview, "RedisReady", "False", "ProvisionFailed", redisErr.Error())
				return r.failPreview(ctx, preview, "RedisError", redisErr.Error())
			}
			preview.Status.RedisService = epRes.ServiceName
			preview.Status.RedisDbIndex = nil
			if !epRes.Ready {
				setCondition(preview, "RedisReady", "False", "Provisioning", epRes.Message)
				preview.Status.ObservedGeneration = preview.Generation
				_ = r.Status().Update(ctx, preview)
				return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
			}
			setCondition(preview, "RedisReady", "True", "Ready", epRes.Message)
			primaryRedisURL = epRes.URL
			for k, v := range epRes.EnvVars {
				secretData[k] = v
				globalSecretEnvs[k] = k
			}
		} else {
			_ = r.ephemeralRedis().Teardown(ctx, r.Client, effectivePreview)

			alloc, redisErr := r.redisAllocator().Allocate(ctx, r.Client, effectivePreview)
			if redisErr != nil {
				if apierrors.IsConflict(redisErr) {
					return ctrl.Result{}, redisErr
				}
				setCondition(preview, "RedisReady", "False", "AllocationFailed", redisErr.Error())
				return r.failPreview(ctx, preview, "RedisError", redisErr.Error())
			}
			idx := alloc.DBIndex
			preview.Status.RedisDbIndex = &idx
			preview.Status.RedisService = ""
			setCondition(preview, "RedisReady", "True", "Allocated", fmt.Sprintf("Allocated Redis logical DB %d", idx))
			primaryRedisURL = alloc.URL
			for k, v := range alloc.EnvVars {
				secretData[k] = v
				globalSecretEnvs[k] = k
			}
		}
	} else {
		_ = r.ephemeralRedis().Teardown(ctx, r.Client, effectivePreview)
		_, _ = r.redisAllocator().ReleaseWithWarning(ctx, r.Client, effectivePreview)
		preview.Status.RedisService = ""
		preview.Status.RedisDbIndex = nil
	}

	// Build trusted profile-hook secret data (DB/Redis + profile EphemeralServices + persisted profile-hook outputs ONLY, never caller outputs - S9).
	profileSecretData := make(map[string]string, len(secretData))
	for k, v := range secretData {
		profileSecretData[k] = v
	}

	// 8b. Provision generic ephemeralServices (e.g. OpenBao with Declarative Self-Init, Vault, MinIO, Kafka)
	// and prune any stale ephemeral services. Runs after Postgres/Redis so configFiles can reference preview DB/Redis.
	ephTplCtx := buildEphemeralTemplateContext(preview, primaryPGURL, primaryRedisURL)
	extraTemplateVars := map[string]string{
		"{{.PostgresURL}}":      ephTplCtx.PostgresURL,
		"{{.PostgresHost}}":     ephTplCtx.PostgresHost,
		"{{.PostgresPort}}":     ephTplCtx.PostgresPort,
		"{{.PostgresDatabase}}": ephTplCtx.PostgresDatabase,
		"{{.PostgresUser}}":     ephTplCtx.PostgresUser,
		"{{.PostgresPassword}}": ephTplCtx.PostgresPassword,
		"{{.RedisURL}}":         ephTplCtx.RedisURL,
	}
	esoTplCtx := eso.TemplateContext{
		PreviewName:       preview.Name,
		BaseNamespace:     ns,
		PreviewSecretName: preview.SecretName(),
		EphemeralHosts:    map[string]string{},
		EphemeralURLs:     map[string]string{},
		EphemeralAuthSecs: map[string]string{},
		EphemeralSecrets:  map[string]map[string]string{},
	}

	ephResults, ephErr := r.ephemeralServices().ProvisionAll(ctx, r.Client, preview, resolved.EphemeralServices, ephTplCtx)
	if ephErr != nil {
		if apierrors.IsConflict(ephErr) {
			return ctrl.Result{}, ephErr
		}
		setCondition(preview, "EphemeralServicesReady", "False", "ProvisionFailed", ephErr.Error())
		return r.failPreview(ctx, preview, "EphemeralServiceError", ephErr.Error())
	}
	if len(ephResults) > 0 {
		allEphReady := true
		var waitingEphMsg string
		ephStatuses := make([]previewv1alpha1.EphemeralServiceStatus, 0, len(ephResults))
		for _, res := range ephResults {
			ephStatuses = append(ephStatuses, previewv1alpha1.EphemeralServiceStatus{
				Name:           res.Name,
				ServiceName:    res.ServiceName,
				Address:        res.URL,
				AuthSecretName: res.AuthSecretName,
				Ready:          res.Ready,
				Message:        res.Message,
			})
			esoTplCtx.EphemeralHosts[res.Name] = res.Host
			esoTplCtx.EphemeralURLs[res.Name] = res.URL
			if res.AuthSecretName != "" {
				esoTplCtx.EphemeralAuthSecs[res.Name] = res.AuthSecretName
				extraTemplateVars["{{.EphemeralService."+res.Name+".AuthSecretName}}"] = res.AuthSecretName
			}
			extraTemplateVars["{{.EphemeralService."+res.Name+".Host}}"] = res.Host
			extraTemplateVars["{{.EphemeralService."+res.Name+".URL}}"] = res.URL
			if len(res.GeneratedSecrets) > 0 {
				esoTplCtx.EphemeralSecrets[res.Name] = res.GeneratedSecrets
				for sk, sv := range res.GeneratedSecrets {
					extraTemplateVars["{{.EphemeralService."+res.Name+".Secret."+sk+"}}"] = sv
				}
			}

			if !res.Ready {
				allEphReady = false
				if waitingEphMsg == "" {
					waitingEphMsg = res.Message
				}
				continue
			}

			_, isProfileEph := resolved.ProfileEphemeralServiceNames[res.Name]
			for envName, val := range res.InjectEnv {
				if isUnsafeInjectedEnvName(envName) {
					continue
				}
				if len(res.Services) > 0 {
					secKey := fmt.Sprintf("eph_%s__%s", res.Name, envName)
					secretData[secKey] = val
					if isProfileEph {
						profileSecretData[secKey] = val
					}
					for _, targetSvc := range res.Services {
						if perSvcSecretEnvs[targetSvc] == nil {
							perSvcSecretEnvs[targetSvc] = map[string]string{}
						}
						perSvcSecretEnvs[targetSvc][envName] = secKey
					}
				} else {
					secretData[envName] = val
					globalSecretEnvs[envName] = envName
					if isProfileEph {
						profileSecretData[envName] = val
					}
				}
			}
		}
		preview.Status.EphemeralServices = ephStatuses

		if !allEphReady {
			setCondition(preview, "EphemeralServicesReady", "False", "Provisioning", waitingEphMsg)
			preview.Status.ObservedGeneration = preview.Generation
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
		setCondition(preview, "EphemeralServicesReady", "True", "Ready", fmt.Sprintf("Provisioned %d ephemeral service(s)", len(ephResults)))
	} else {
		preview.Status.EphemeralServices = nil
	}

	for k, v := range loadPersistedHookOutputs(ctx, r.Client, ns, profileHookSecretName(preview.Name), preview.Status.HookOutputKeys) {
		if !isUnsafeInjectedEnvName(k) {
			profileSecretData[k] = v
		}
	}

	// Preserve previously collected hook outputs across reconciles (even after Once hook Jobs are TTL-deleted - X3/X4).
	allHookOutputs := loadPersistedHookOutputs(ctx, r.Client, ns, preview.SecretName(), preview.Status.HookOutputKeys)
	for k, v := range allHookOutputs {
		if isUnsafeInjectedEnvName(k) {
			delete(allHookOutputs, k)
			continue
		}
		secretData[k] = v
		globalSecretEnvs[k] = k
	}

	// 9. Reconcile shared per-preview Secrets before preProvision hooks so hooks can read DB/Redis URLs.
	hasSecret := len(secretData) > 0
	if hasSecret {
		if err := reconcileSecret(ctx, r.Client, r.Scheme, preview, secretData); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, fmt.Errorf("reconcile secret: %w", err)
		}
		if err := reconcileNamedSecret(ctx, r.Client, r.Scheme, preview, profileHookSecretName(preview.Name), profileSecretData); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, fmt.Errorf("reconcile profile hook secret: %w", err)
		}
	}

	// 9b. Pre-create ephemeralPVC volumes before preProvision hooks run so setup hooks receive KLADOS_PVC_<VOL> (X4).
	pvcEnvs, pvcErr := preCreatePreviewPVCs(ctx, r.Client, r.Scheme, preview, services)
	if pvcErr != nil {
		setCondition(preview, "WorkloadReady", "False", "PVCFailed", pvcErr.Error())
		return r.failPreview(ctx, preview, "WorkloadError", pvcErr.Error())
	}

	// 9c. Persist active postTeardown hooks in status so removing a service or deleting its ServiceProfile
	// can never skip teardown cleanup (L11).
	var currentPostHooks []previewv1alpha1.HookJobSpec
	if resolved.Hooks != nil {
		currentPostHooks = resolved.Hooks.PostTeardown
	}
	preview.Status.RegisteredTeardownHooks = mergeRegisteredTeardownHooks(
		preview.Status.RegisteredTeardownHooks,
		currentPostHooks,
		resolved.ProfileHookNames,
		pvcEnvs,
	)

	// 9d. Forget setup hooks of removed services so they run again if the service is added back (L12).
	var currentPreHooks []previewv1alpha1.HookJobSpec
	if resolved.Hooks != nil {
		currentPreHooks = resolved.Hooks.PreProvision
	}
	if err := forgetRemovedPreProvisionHooks(ctx, r.Client, preview, currentPreHooks, resolved.ProfileHookNames); err != nil {
		return ctrl.Result{}, fmt.Errorf("forget removed preProvision hooks: %w", err)
	}

	// 10. Run preProvision lifecycle hooks (X1, X3, X4, S9) and collect dynamic key/value outputs into preview Secret & ConfigMaps!
	if resolved.Hooks != nil && len(resolved.Hooks.PreProvision) > 0 {
		hooksDone, hookOutRes, newlyCompleted, hookMsg, hookErr := reconcileHooks(
			ctx, r.Client, r.Scheme, r.PodDefaults, preview, "pre",
			resolved.Hooks.PreProvision, hasSecret, preview.Status.CompletedHooks, pvcEnvs, resolved.ProfileHookNames,
		)
		if len(newlyCompleted) > 0 {
			preview.Status.CompletedHooks = mergeUniqueStrings(preview.Status.CompletedHooks, newlyCompleted)
		}
		if len(hookOutRes.All) > 0 {
			for k, v := range hookOutRes.All {
				allHookOutputs[k] = v
				secretData[k] = v
				globalSecretEnvs[k] = k
			}
			for k, v := range hookOutRes.Profile {
				profileSecretData[k] = v
			}
			outputKeys := make([]string, 0, len(allHookOutputs))
			for k := range allHookOutputs {
				outputKeys = append(outputKeys, k)
			}
			sort.Strings(outputKeys)
			preview.Status.HookOutputKeys = outputKeys
			hasSecret = true
			if err := reconcileSecret(ctx, r.Client, r.Scheme, preview, secretData); err != nil {
				if apierrors.IsConflict(err) {
					return ctrl.Result{}, err
				}
				return ctrl.Result{}, fmt.Errorf("reconcile secret with hook outputs: %w", err)
			}
			if err := reconcileNamedSecret(ctx, r.Client, r.Scheme, preview, profileHookSecretName(preview.Name), profileSecretData); err != nil {
				if apierrors.IsConflict(err) {
					return ctrl.Result{}, err
				}
				return ctrl.Result{}, fmt.Errorf("reconcile profile secret with hook outputs: %w", err)
			}
		}
		if hookErr != nil {
			setCondition(preview, "HooksReady", "False", "PreProvisionFailed", hookErr.Error())
			return r.failPreview(ctx, preview, "HookError", hookErr.Error())
		}
		if !hooksDone {
			setCondition(preview, "HooksReady", "False", "Running", hookMsg)
			preview.Status.ObservedGeneration = preview.Generation
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
		setCondition(preview, "HooksReady", "True", "Completed", hookMsg)
	} else if len(preview.Status.RegisteredTeardownHooks) == 0 {
		preview.Status.HookOutputKeys = nil
	}

	// 10b. Reconcile External Secrets Operator (ESO) SecretStore & cloned ExternalSecrets (after ephemeralServices & preProvision hooks).
	var esoSecretRenameMap map[string]string
	if resolved.ExternalSecrets != nil && resolved.ExternalSecrets.IsEnabled() {
		podSpecs := make([]*corev1.PodSpec, 0, len(services))
		for _, svc := range services {
			if bw := baselineWorkloads[svc.TargetService]; bw != nil {
				podSpecs = append(podSpecs, &bw.Template.Spec)
			}
		}
		refSecrets := eso.CollectReferencedPodSecrets(podSpecs)
		esoTplCtx.HookOutputs = allHookOutputs

		esoRes, esoErr := r.esoReconciler().Reconcile(ctx, r.Client, preview, resolved.ExternalSecrets, refSecrets, esoTplCtx)
		if esoErr != nil {
			if apierrors.IsConflict(esoErr) {
				return ctrl.Result{}, esoErr
			}
			setCondition(preview, "ExternalSecretsReady", "False", "SyncFailed", esoErr.Error())
			return r.failPreview(ctx, preview, "ExternalSecretsError", esoErr.Error())
		}
		preview.Status.ExternalSecrets = &previewv1alpha1.ExternalSecretsStatus{
			APIVersion:    esoRes.APIVersion,
			StoreName:     esoRes.StoreName,
			ClonedSecrets: esoRes.ClonedSecrets,
			Ready:         esoRes.Ready,
			Message:       esoRes.Message,
		}
		if !esoRes.Ready {
			setCondition(preview, "ExternalSecretsReady", "False", "Syncing", esoRes.Message)
			preview.Status.ObservedGeneration = preview.Generation
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
		esoSecretRenameMap = esoRes.ClonedSecrets
		setCondition(preview, "ExternalSecretsReady", "True", "Ready", esoRes.Message)
	} else {
		if preview.Status.ExternalSecrets != nil {
			if err := r.esoReconciler().Teardown(ctx, r.Client, preview); err != nil {
				return ctrl.Result{}, fmt.Errorf("cleanup stale externalSecrets: %w", err)
			}
			preview.Status.ExternalSecrets = nil
		}
	}

	// 11. Reconcile each swapped service's Deployment/StatefulSet (scaling to 0 if sleeping), optional Service, and NetworkPolicies.
	desiredReplicas := int32(1)
	if shouldSleep {
		desiredReplicas = 0
	}

	artifacts := newWorkloadArtifacts()
	allReady := true
	var podDiagnostics []string
	svcReadyMap := make(map[string]bool, len(services))
	svcDiagMap := make(map[string]string, len(services))
	svcDevPortsMap := make(map[string][]int32, len(services))

	anyDev := false
	for _, svc := range services {
		if svc.Dev.IsEnabled() {
			anyDev = true
			break
		}
	}
	var (
		devPolicy     DevRuntimePolicy
		devAuthSecret string
		tunnelImage   string
	)
	if anyDev {
		var devPolErr error
		devPolicy, devPolErr = r.Policy.ResolveDevPolicy(ctx, r.Client, preview)
		if devPolErr != nil {
			return ctrl.Result{}, fmt.Errorf("resolve dev policy: %w", devPolErr)
		}
		var secErr error
		devAuthSecret, secErr = reconcileDevAuthSecret(ctx, r.Client, r.Scheme, preview, artifacts)
		if secErr != nil {
			if apierrors.IsConflict(secErr) {
				return ctrl.Result{}, secErr
			}
			setCondition(preview, "WorkloadReady", "False", "DevAuthSecretFailed", secErr.Error())
			return r.failPreview(ctx, preview, "WorkloadError", secErr.Error())
		}
		tunnelImage = r.PodDefaults.EffectiveTunnelImage(DefaultTunnelImage)
	}

	for _, svc := range services {
		svcSecretEnvs := mergeSecretEnvMaps(globalSecretEnvs, perSvcSecretEnvs[svc.TargetService])
		bw := baselineWorkloads[svc.TargetService]
		var lockedEnvs []previewv1alpha1.EnvVarOverride
		if resolved.LockedEnvOverrides != nil {
			lockedEnvs = resolved.LockedEnvOverrides[svc.TargetService]
		}

		ready, diagMsg, devPorts, wErr := reconcileWorkload(ctx, r.Client, r.Scheme, preview, svc, bw, baselineSvcs[svc.TargetService], svcSecretEnvs, swappedSvcHosts, lockedEnvs, allHookOutputs, extraTemplateVars, esoSecretRenameMap, desiredReplicas, devPolicy, tunnelImage, devAuthSecret, artifacts)
		if wErr != nil {
			if apierrors.IsConflict(wErr) {
				return ctrl.Result{}, wErr
			}
			setCondition(preview, "WorkloadReady", "False", "ReconcileFailed", wErr.Error())
			return r.failPreview(ctx, preview, "WorkloadError", wErr.Error())
		}

		if err := reconcileService(ctx, r.Client, r.Scheme, preview, svc, baselineSvcs[svc.TargetService], artifacts); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{}, err
			}
			setCondition(preview, "WorkloadReady", "False", "ServiceFailed", err.Error())
			return r.failPreview(ctx, preview, "ServiceError", err.Error())
		}

		if err := reconcileNetworkPolicies(ctx, r.Client, r.Scheme, preview, svc, bw.Template.Labels, artifacts); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{}, err
			}
			setCondition(preview, "WorkloadReady", "False", "NetworkPolicyFailed", err.Error())
			return r.failPreview(ctx, preview, "NetworkPolicyError", err.Error())
		}

		svcReadyMap[svc.TargetService] = ready
		svcDiagMap[svc.TargetService] = diagMsg
		svcDevPortsMap[svc.TargetService] = devPorts
		if !ready {
			allReady = false
			if diagMsg != "" {
				podDiagnostics = append(podDiagnostics, diagMsg)
			}
		}
	}

	// 12. Run stale postTeardown hooks for any removed services (L11) before pruning their PVCs,
	// and prune stale workloads/services/ConfigMaps/PVCs/NetworkPolicies (L1).
	staleTeardown := findStaleTeardownHooks(preview.Status.RegisteredTeardownHooks, currentPostHooks, resolved.ProfileHookNames)
	if len(staleTeardown) > 0 {
		// Stop removed workloads/Services first while keeping their PVCs alive until postTeardown finishes.
		if err := cleanupStaleWorkloads(ctx, r.Client, ns, preview.Name, artifacts, false); err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup stale workloads before teardown hooks: %w", err)
		}

		staleSpecs := make([]previewv1alpha1.HookJobSpec, 0, len(staleTeardown))
		staleProfNames := make(map[string]struct{}, len(staleTeardown))
		stalePVCEnvs := make(map[string]string)
		staleDropNames := make(map[string]struct{}, len(staleTeardown))
		staleDropKeys := make(map[string]struct{}, len(staleTeardown))
		for _, reg := range staleTeardown {
			staleSpecs = append(staleSpecs, *reg.Hook.DeepCopy())
			staleDropNames[reg.Hook.Name] = struct{}{}
			staleDropKeys[hookCompletionKeyForOrigin("post", reg.Hook.Name, preview.Generation, reg.Hook.RunPolicy, reg.FromProfile)] = struct{}{}
			if reg.FromProfile {
				staleProfNames["post:"+reg.Hook.Name] = struct{}{}
			}
			for k, v := range reg.PVCEnvVars {
				stalePVCEnvs[k] = v
			}
		}

		staleDone, _, newlyCompleted, hookMsg, hookErr := reconcileHooks(
			ctx, r.Client, r.Scheme, r.PodDefaults, preview, "post",
			staleSpecs, true, preview.Status.CompletedHooks, stalePVCEnvs, staleProfNames,
		)
		if len(newlyCompleted) > 0 {
			preview.Status.CompletedHooks = mergeUniqueStrings(preview.Status.CompletedHooks, newlyCompleted)
		}
		if hookErr != nil {
			setCondition(preview, "HooksReady", "False", "StaleTeardownFailed", hookErr.Error())
			return r.failPreview(ctx, preview, "HookError", hookErr.Error())
		}
		if !staleDone {
			setCondition(preview, "HooksReady", "False", "TeardownRunning", hookMsg)
			preview.Status.ObservedGeneration = preview.Generation
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}

		// Stale postTeardown hooks succeeded: persist their removal from RegisteredTeardownHooks
		// before deleting their Jobs so a status conflict cannot re-run completed teardown hooks.
		preview.Status.RegisteredTeardownHooks = removeRegisteredTeardownHooks(preview.Status.RegisteredTeardownHooks, staleDropNames)
		preview.Status.CompletedHooks = removeCompletedHookKeys(preview.Status.CompletedHooks, staleDropKeys)
		if err := r.Status().Update(ctx, preview); err != nil {
			return ctrl.Result{}, err
		}
		deleteSpecificHookJobs(ctx, r.Client, preview, "post", staleSpecs)
	}

	if err := cleanupStaleWorkloads(ctx, r.Client, ns, preview.Name, artifacts, true); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup stale workloads: %w", err)
	}

	// 13. Reconcile separate Gateway API HTTPRoutes (header/baggage, subdomain/proxy, GAMMA mesh) & prune stale routes.
	routingResults, routeErr := reconcileAllRouting(ctx, r.Client, r.Scheme, preview, services, baselineSvcs)
	if routeErr != nil {
		if apierrors.IsConflict(routeErr) {
			return ctrl.Result{}, routeErr
		}
		setCondition(preview, "RoutingReady", "False", "ReconcileFailed", routeErr.Error())
		return r.failPreview(ctx, preview, "RoutingError", routeErr.Error())
	}

	svcStatuses := make([]previewv1alpha1.ServiceStatus, 0, len(services))
	primaryURLSet := false
	for i, svc := range services {
		rInfo := routingResults[svc.TargetService]
		if i == 0 {
			preview.Status.RoutingHeader = rInfo.RoutingHeader
			preview.Status.PreviewURL = rInfo.PreviewURL
		}
		if !primaryURLSet && (effectiveHTTPRouteRef(preview, svc) != "" || (rInfo.PreviewURL != "" && !strings.Contains(rInfo.PreviewURL, ".svc:"))) {
			preview.Status.PreviewURL = rInfo.PreviewURL
			primaryURLSet = true
		}
		bw := baselineWorkloads[svc.TargetService]
		statusImage := svc.Image
		if statusImage == "" {
			statusImage = bw.primaryImage(svc.ContainerName)
		}
		var devMode previewv1alpha1.DevMode
		var svcDevSecret string
		if svc.Dev.IsEnabled() {
			devMode = svc.Dev.EffectiveMode()
			svcDevSecret = devAuthSecret
			if devMode == previewv1alpha1.DevModeTunnel {
				statusImage = tunnelImage
			} else if svc.Dev.Sync != nil && svc.Dev.Sync.Image != "" {
				statusImage = svc.Dev.Sync.Image
			}
		}
		manifestPatched := !bw.FromManifest && svc.Manifest != nil &&
			((svc.Manifest.PodSpecPatch != nil && len(strings.TrimSpace(string(svc.Manifest.PodSpecPatch.Raw))) > 0) ||
				len(svc.Manifest.PodAnnotations) > 0 || len(svc.Manifest.RemovePodAnnotations) > 0 ||
				svc.Manifest.Service != nil)
		svcStatuses = append(svcStatuses, previewv1alpha1.ServiceStatus{
			TargetService:       svc.TargetService,
			WorkloadKind:        bw.Kind,
			WorkloadName:        preview.WorkloadNameFor(svc.TargetService),
			Image:               statusImage,
			Ready:               svcReadyMap[svc.TargetService],
			Message:             svcDiagMap[svc.TargetService],
			PreviewURL:          rInfo.PreviewURL,
			MeshRouteName:       rInfo.MeshRouteName,
			ManifestPatched:     manifestPatched,
			CreatedFromManifest: bw.FromManifest,
			DevMode:             devMode,
			DevPorts:            svcDevPortsMap[svc.TargetService],
			DevSecretName:       svcDevSecret,
		})
	}
	preview.Status.Services = svcStatuses
	setCondition(preview, "RoutingReady", "True", "Configured", fmt.Sprintf("Gateway API routing configured for %d service(s)", len(services)))

	// 14. Update Status (Sleeping, Provisioning, or Ready) & requeue.
	preview.Status.ObservedGeneration = preview.Generation
	prevPhase := preview.Status.Phase

	if shouldSleep {
		preview.Status.Sleeping = true
		preview.Status.Phase = previewv1alpha1.PhaseSleeping
		setCondition(preview, "WorkloadReady", "False", "Sleeping", fmt.Sprintf("Scaled to 0 replicas after %s idle", preview.Spec.IdleSleepAfter))
		if err := r.Status().Update(ctx, preview); err != nil {
			return ctrl.Result{}, err
		}
		if prevPhase != previewv1alpha1.PhaseSleeping {
			previewPhaseTransitionsTotal.WithLabelValues(preview.Namespace, string(previewv1alpha1.PhaseSleeping)).Inc()
			r.recordEvent(preview, corev1.EventTypeNormal, "Sleeping", fmt.Sprintf("Preview scaled to 0 replicas after %s idle", preview.Spec.IdleSleepAfter))
		}
		return ctrl.Result{RequeueAfter: remaining}, nil
	}

	preview.Status.Sleeping = false

	if !allReady {
		preview.Status.Phase = previewv1alpha1.PhaseProvisioning
		waitReason := "WaitingForPods"
		waitMsg := "Waiting for all preview pods to become ready"
		if len(podDiagnostics) > 0 {
			sort.Strings(podDiagnostics)
			waitReason = "PodIssue"
			waitMsg = strings.Join(podDiagnostics, "; ")
			r.recordEvent(preview, corev1.EventTypeWarning, "PodIssue", waitMsg)
		}
		setCondition(preview, "WorkloadReady", "False", waitReason, waitMsg)
		if err := r.Status().Update(ctx, preview); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
	}

	preview.Status.Phase = previewv1alpha1.PhaseReady
	setCondition(preview, "WorkloadReady", "True", "Ready", fmt.Sprintf("All %d preview workload(s) available", len(services)))
	setCondition(preview, "Ready", "True", "Ready", "PreviewEnvironment is ready")
	if err := r.Status().Update(ctx, preview); err != nil {
		return ctrl.Result{}, err
	}

	if prevPhase != previewv1alpha1.PhaseReady {
		previewPhaseTransitionsTotal.WithLabelValues(preview.Namespace, string(previewv1alpha1.PhaseReady)).Inc()
		startTime := preview.CreationTimestamp.Time
		if preview.Status.LastDeployedAt != nil && !preview.Status.LastDeployedAt.IsZero() {
			startTime = preview.Status.LastDeployedAt.Time
		}
		if !startTime.IsZero() {
			provisionDurationSeconds.Observe(r.now().Sub(startTime).Seconds())
		}
		r.recordEvent(preview, corev1.EventTypeNormal, "Ready", fmt.Sprintf("PreviewEnvironment ready at %s", preview.Status.PreviewURL))
	}

	requeueAfter := remaining
	if untilSleep > 0 && untilSleep < requeueAfter {
		requeueAfter = untilSleep
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *PreviewEnvironmentReconciler) reconcileDelete(ctx context.Context, preview *previewv1alpha1.PreviewEnvironment) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(preview, FinalizerName) {
		return ctrl.Result{}, nil
	}

	if preview.Status.Phase != previewv1alpha1.PhaseTerminating {
		preview.Status.Phase = previewv1alpha1.PhaseTerminating
		preview.Status.ObservedGeneration = preview.Generation
		_ = r.Status().Update(ctx, preview)
		previewPhaseTransitionsTotal.WithLabelValues(preview.Namespace, string(previewv1alpha1.PhaseTerminating)).Inc()
		r.recordEvent(preview, corev1.EventTypeNormal, "Terminating", "Tearing down PreviewEnvironment resources")
	}

	// Resolve profiles in teardown-safe mode (ignoring caller policy/image validation errors)
	// so profile-attached postTeardown hooks & Postgres/Redis always tear down cleanly.
	resolved := resolvePreviewForTeardown(ctx, r.Client, preview)
	effectivePreview := preview.DeepCopy()
	var effectiveHooks *previewv1alpha1.HooksSpec
	effectiveServices := preview.EffectiveServices()
	if resolved != nil {
		effectivePreview.Spec.Postgres = resolved.Postgres
		effectivePreview.Spec.Redis = resolved.Redis
		effectiveHooks = resolved.Hooks
		effectiveServices = resolved.Services
	} else {
		effectiveHooks = preview.Spec.Hooks
	}

	// 1. Remove preview HTTPRoutes.
	if err := cleanupRouting(ctx, r.Client, preview); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup routing: %w", err)
	}

	// 2. Delete preview workloads, Services, ConfigMaps, NetworkPolicies, and cloned ESO ExternalSecrets/SecretStore
	// (keep PVCs, Secret, and ephemeralServices until postTeardown hooks finish).
	if err := cleanupWorkloads(ctx, r.Client, preview, false); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup workloads: %w", err)
	}
	if err := r.esoReconciler().Teardown(ctx, r.Client, preview); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup externalSecrets: %w", err)
	}

	// 3. Run postTeardown hooks (X1, X3, X4, S9, L11) — combining currently active hooks with any
	// previously registered hooks from Status.RegisteredTeardownHooks so removed services or deleted
	// ServiceProfiles can never skip cleanup.
	var currentDeleteHooks []previewv1alpha1.HookJobSpec
	if effectiveHooks != nil {
		currentDeleteHooks = effectiveHooks.PostTeardown
	}
	var resolvedProfNames map[string]struct{}
	if resolved != nil {
		resolvedProfNames = resolved.ProfileHookNames
	}
	deleteHooks, deleteProfNames, teardownPVCEnvs := combineDeleteTeardownHooks(
		preview.Status.RegisteredTeardownHooks,
		currentDeleteHooks,
		resolvedProfNames,
		collectPreviewPVCEnvVars(preview, effectiveServices),
	)
	if len(deleteHooks) > 0 {
		hooksDone, _, newlyCompleted, hookMsg, hookErr := reconcileHooks(
			ctx, r.Client, r.Scheme, r.PodDefaults, preview, "post",
			deleteHooks, true, preview.Status.CompletedHooks, teardownPVCEnvs, deleteProfNames,
		)
		if len(newlyCompleted) > 0 {
			preview.Status.CompletedHooks = mergeUniqueStrings(preview.Status.CompletedHooks, newlyCompleted)
		}
		if hookErr != nil {
			r.recordEvent(preview, corev1.EventTypeWarning, "PostTeardownHookFailed", hookErr.Error())
			return ctrl.Result{}, fmt.Errorf("postTeardown hooks: %w", hookErr)
		}
		if !hooksDone {
			setCondition(preview, "HooksReady", "False", "TeardownRunning", hookMsg)
			_ = r.Status().Update(ctx, preview)
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
		// Persist completed postTeardown hooks BEFORE cleanupHookJobs deletes their finished Jobs,
		// so a subsequent Postgres/Redis requeue or finalizer conflict can never re-run teardown hooks.
		if len(newlyCompleted) > 0 {
			key := types.NamespacedName{Namespace: preview.Namespace, Name: preview.Name}
			if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
				latest := &previewv1alpha1.PreviewEnvironment{}
				if err := r.Get(ctx, key, latest); err != nil {
					return err
				}
				latest.Status.CompletedHooks = mergeUniqueStrings(latest.Status.CompletedHooks, newlyCompleted)
				if err := r.Status().Update(ctx, latest); err != nil {
					return err
				}
				preview.ResourceVersion = latest.ResourceVersion
				preview.Status.CompletedHooks = latest.Status.CompletedHooks
				return nil
			}); err != nil {
				return ctrl.Result{}, err
			}
		}
	}

	// 4. Delete hook Jobs, hook output Secret, preview PVCs, shared preview Secret, and ephemeralServices.
	_ = cleanupHookJobs(ctx, r.Client, preview)
	if err := cleanupWorkloads(ctx, r.Client, preview, true); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup preview secret and pvcs: %w", err)
	}
	if err := r.ephemeralServices().TeardownAll(ctx, r.Client, preview); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup ephemeral services: %w", err)
	}

	// 5. Clean up Postgres (both current spec DBs and any previously recorded Status.PostgresDatabases not in spec).
	pgOpts := postgres.Options{
		Scheme:      r.Scheme,
		PodDefaults: r.PodDefaults,
		Now:         r.Now,
	}
	var teardownDesiredDBs []previewv1alpha1.PostgresDatabaseSpec
	if effectivePreview.Spec.Postgres.IsEnabled() {
		teardownDesiredDBs = effectivePreview.Spec.Postgres.EffectiveDatabases()
		done, err := postgres.TeardownAllWithOptions(ctx, r.Client, effectivePreview, pgOpts)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup postgres: %w", err)
		}
		if !done {
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
	}
	if len(preview.Status.PostgresDatabases) > 0 {
		done, err := postgres.TeardownStaleDatabasesWithOptions(ctx, r.Client, effectivePreview, preview.Status.PostgresDatabases, teardownDesiredDBs, pgOpts)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup stale postgres: %w", err)
		}
		if !done {
			return ctrl.Result{RequeueAfter: requeueProvisioning}, nil
		}
	}

	// 6. Clean up Redis (ephemeral resources AND logical-db lease with unreachable-Redis timeout safety - D3).
	if err := r.ephemeralRedis().Teardown(ctx, r.Client, effectivePreview); err != nil {
		return ctrl.Result{}, fmt.Errorf("cleanup ephemeral redis: %w", err)
	}
	if effectivePreview.Spec.Redis.IsEnabled() && effectivePreview.Spec.Redis.EffectiveMode() == previewv1alpha1.RedisModeLogicalDB {
		warn, err := r.redisAllocator().ReleaseWithWarning(ctx, r.Client, effectivePreview)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup redis: %w", err)
		}
		if warn != "" {
			r.recordEvent(preview, corev1.EventTypeWarning, "RedisFlushSkipped", warn)
		}
	}

	// 7. Remove finalizer (retrying on conflict in case a status update just advanced resourceVersion).
	key := types.NamespacedName{Namespace: preview.Namespace, Name: preview.Name}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &previewv1alpha1.PreviewEnvironment{}
		if err := r.Get(ctx, key, latest); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if !controllerutil.ContainsFinalizer(latest, FinalizerName) {
			return nil
		}
		controllerutil.RemoveFinalizer(latest, FinalizerName)
		return r.Update(ctx, latest)
	}); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *PreviewEnvironmentReconciler) failPreview(ctx context.Context, preview *previewv1alpha1.PreviewEnvironment, reason, message string) (ctrl.Result, error) {
	reconcileErrorsTotal.WithLabelValues(reason).Inc()
	if preview.Status.Phase != previewv1alpha1.PhaseFailed {
		previewPhaseTransitionsTotal.WithLabelValues(preview.Namespace, string(previewv1alpha1.PhaseFailed)).Inc()
	}
	r.recordEvent(preview, corev1.EventTypeWarning, reason, message)

	preview.Status.Phase = previewv1alpha1.PhaseFailed
	preview.Status.ObservedGeneration = preview.Generation
	setCondition(preview, "Ready", "False", reason, message)
	if err := r.Status().Update(ctx, preview); err != nil && apierrors.IsConflict(err) {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
}

func buildEphemeralTemplateContext(preview *previewv1alpha1.PreviewEnvironment, pgURL, redisURL string) ephemeral.TemplateContext {
	tctx := ephemeral.TemplateContext{
		PreviewName:       preview.Name,
		BaseNamespace:     preview.Spec.BaseNamespace,
		PreviewSecretName: preview.SecretName(),
		PostgresURL:       pgURL,
		RedisURL:          redisURL,
	}
	if pgURL != "" {
		if u, err := url.Parse(pgURL); err == nil {
			tctx.PostgresHost = u.Hostname()
			tctx.PostgresPort = u.Port()
			if tctx.PostgresPort == "" {
				tctx.PostgresPort = "5432"
			}
			tctx.PostgresDatabase = strings.TrimPrefix(u.Path, "/")
			if u.User != nil {
				tctx.PostgresUser = u.User.Username()
				tctx.PostgresPassword, _ = u.User.Password()
			}
		}
	}
	return tctx
}

func loadPersistedHookOutputs(ctx context.Context, c client.Client, ns, secretName string, keys []string) map[string]string {
	out := map[string]string{}
	if len(keys) == 0 {
		return out
	}
	sec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secretName}, sec); err != nil {
		return out
	}
	for _, k := range keys {
		if v, ok := sec.Data[k]; ok {
			out[k] = string(v)
		} else if v, ok := sec.StringData[k]; ok {
			out[k] = v
		}
	}
	return out
}

func mergeUniqueStrings(existing, added []string) []string {
	seen := make(map[string]struct{}, len(existing)+len(added))
	out := make([]string, 0, len(existing)+len(added))
	for _, s := range existing {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range added {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func mergeSecretEnvMaps(global, perSvc map[string]string) map[string]string {
	out := make(map[string]string, len(global)+len(perSvc))
	for k, v := range global {
		out[k] = v
	}
	for k, v := range perSvc {
		out[k] = v
	}
	return out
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

func (r *PreviewEnvironmentReconciler) mapBaselineWorkloadToPreviews(ctx context.Context, obj client.Object) []reconcile.Request {
	if obj.GetLabels()["app.kubernetes.io/managed-by"] == "klados" {
		if envName := obj.GetLabels()["klados.io/environment"]; envName != "" {
			return r.findPreviewsByName(ctx, obj.GetNamespace(), envName)
		}
		return nil
	}
	list := &previewv1alpha1.PreviewEnvironmentList{}
	if err := r.List(ctx, list); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range list.Items {
		p := &list.Items[i]
		if p.Spec.BaseNamespace != obj.GetNamespace() {
			continue
		}
		matched := false
		for _, svc := range p.EffectiveServices() {
			if svc.TargetService == obj.GetName() {
				matched = true
				break
			}
		}
		if !matched {
			for _, st := range p.Status.Services {
				if st.TargetService == obj.GetName() {
					matched = true
					break
				}
			}
		}
		if matched {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
		}
	}
	return reqs
}

func (r *PreviewEnvironmentReconciler) mapBaselineRouteToPreviews(ctx context.Context, obj client.Object) []reconcile.Request {
	if obj.GetLabels()["app.kubernetes.io/managed-by"] == "klados" {
		if envName := obj.GetLabels()["klados.io/environment"]; envName != "" {
			return r.findPreviewsByName(ctx, obj.GetNamespace(), envName)
		}
		return nil
	}
	list := &previewv1alpha1.PreviewEnvironmentList{}
	if err := r.List(ctx, list); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range list.Items {
		p := &list.Items[i]
		if p.Spec.BaseNamespace != obj.GetNamespace() {
			continue
		}
		matched := false
		for _, svc := range p.EffectiveServices() {
			if effectiveHTTPRouteRef(p, svc) == obj.GetName() {
				matched = true
				break
			}
		}
		if !matched && p.Spec.Routing != nil {
			for _, extraRef := range p.Spec.Routing.ExtraHTTPRouteRefs {
				if extraRef == obj.GetName() {
					matched = true
					break
				}
			}
			if !matched {
				for _, ov := range p.Spec.Routing.HTTPRouteOverrides {
					if ov.Name == obj.GetName() {
						matched = true
						break
					}
				}
			}
		}
		if matched {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
		}
	}
	return reqs
}

func (r *PreviewEnvironmentReconciler) mapPreviewPodToPreview(ctx context.Context, obj client.Object) []reconcile.Request {
	envName := obj.GetLabels()["klados.io/environment"]
	if envName == "" {
		return nil
	}
	return r.findPreviewsByName(ctx, obj.GetNamespace(), envName)
}

func (r *PreviewEnvironmentReconciler) mapNamespacePolicyOrProfileToPreviews(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &previewv1alpha1.PreviewEnvironmentList{}
	if err := r.List(ctx, list); err != nil {
		return nil
	}
	ns := obj.GetNamespace()
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		if ns == "" || p.Namespace == ns || p.Spec.BaseNamespace == ns {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
		}
	}
	return reqs
}

func (r *PreviewEnvironmentReconciler) findPreviewsByName(ctx context.Context, baseNS, envName string) []reconcile.Request {
	list := &previewv1alpha1.PreviewEnvironmentList{}
	if err := r.List(ctx, list); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range list.Items {
		p := &list.Items[i]
		if p.Name == envName && (p.Namespace == baseNS || p.Spec.BaseNamespace == baseNS) {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
		}
	}
	return reqs
}

// SetupWithManager registers the controller and watches owned resources, baseline workloads/routes,
// ServiceProfiles, KladosPolicies, and KladosClusterPolicies.
func (r *PreviewEnvironmentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&previewv1alpha1.PreviewEnvironment{}).
		Owns(&appsv1.Deployment{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&batchv1.Job{}).
		Owns(&gatewayv1.HTTPRoute{}).
		Watches(&appsv1.Deployment{}, handler.EnqueueRequestsFromMapFunc(r.mapBaselineWorkloadToPreviews)).
		Watches(&appsv1.StatefulSet{}, handler.EnqueueRequestsFromMapFunc(r.mapBaselineWorkloadToPreviews)).
		Watches(&gatewayv1.HTTPRoute{}, handler.EnqueueRequestsFromMapFunc(r.mapBaselineRouteToPreviews)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPreviewPodToPreview)).
		Watches(&previewv1alpha1.ServiceProfile{}, handler.EnqueueRequestsFromMapFunc(r.mapNamespacePolicyOrProfileToPreviews)).
		Watches(&previewv1alpha1.KladosPolicy{}, handler.EnqueueRequestsFromMapFunc(r.mapNamespacePolicyOrProfileToPreviews)).
		Watches(&previewv1alpha1.KladosClusterPolicy{}, handler.EnqueueRequestsFromMapFunc(r.mapNamespacePolicyOrProfileToPreviews)).
		Complete(r)
}
