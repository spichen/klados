package v1alpha1

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func boolPtr(v bool) *bool    { return &v }
func strPtr(v string) *string { return &v }
func i32Ptr(v int32) *int32   { return &v }
func i64Ptr(v int64) *int64   { return &v }

func TestDeepCopy_AllTypesPopulatedAndNil(t *testing.T) {
	now := metav1.Now()
	dbIdx := int32(3)
	resReq := &corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")},
	}

	// Nil receivers for every generated DeepCopy / DeepCopyObject
	var nilCM *ConfigMapOverride
	if nilCM.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilCO *ContainerOverride
	if nilCO.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilEnv *EnvVarOverride
	if nilEnv.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilHook *HookJobSpec
	if nilHook.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilHooks *HooksSpec
	if nilHooks.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilPVC *PVCVolumeOverride
	if nilPVC.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilCP *KladosClusterPolicy
	if nilCP.DeepCopy() != nil || nilCP.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilCPL *KladosClusterPolicyList
	if nilCPL.DeepCopy() != nil || nilCPL.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilP *KladosPolicy
	if nilP.DeepCopy() != nil || nilP.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilPL *KladosPolicyList
	if nilPL.DeepCopy() != nil || nilPL.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilPS *KladosPolicySpec
	if nilPS.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilPGDB *PostgresDatabaseSpec
	if nilPGDB.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilPGDBS *PostgresDatabaseStatus
	if nilPGDBS.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilPG *PostgresSpec
	if nilPG.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilSplit *PostgresSplitEnvSpec
	if nilSplit.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilCond *PreviewCondition
	if nilCond.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilPE *PreviewEnvironment
	if nilPE.DeepCopy() != nil || nilPE.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilPEL *PreviewEnvironmentList
	if nilPEL.DeepCopy() != nil || nilPEL.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilPES *PreviewEnvironmentSpec
	if nilPES.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilPESt *PreviewEnvironmentStatus
	if nilPESt.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilRedis *RedisSpec
	if nilRedis.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilRouting *RoutingSpec
	if nilRouting.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilSO *ServiceOverride
	if nilSO.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilSP *ServiceProfile
	if nilSP.DeepCopy() != nil || nilSP.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilSPL *ServiceProfileList
	if nilSPL.DeepCopy() != nil || nilSPL.DeepCopyObject() != nil {
		t.Fatal("expected nil")
	}
	var nilSPS *ServiceProfileSpec
	if nilSPS.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilSPW *ServiceProfileWorkload
	if nilSPW.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilSS *ServiceStatus
	if nilSS.DeepCopy() != nil {
		t.Fatal("expected nil")
	}
	var nilVO *VolumeOverride
	if nilVO.DeepCopy() != nil {
		t.Fatal("expected nil")
	}

	// Populated objects exercising every slice, map, and pointer field
	cm := &ConfigMapOverride{Name: "cfg", Data: map[string]string{"k": "v"}}
	cmCopy := cm.DeepCopy()
	cmCopy.Data["k"] = "mutated"
	if cm.Data["k"] != "v" {
		t.Fatal("ConfigMapOverride not deep-copied")
	}

	ev := &EnvVarOverride{
		Name: "E",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "s"}, Key: "k"},
		},
	}
	if ev.DeepCopy().ValueFrom.SecretKeyRef.Name != "s" {
		t.Fatal("EnvVarOverride not deep-copied")
	}

	co := &ContainerOverride{
		Name:         "app",
		Image:        "img:1",
		EnvOverrides: []EnvVarOverride{*ev},
		Resources:    resReq,
	}
	if co.DeepCopy().Resources == resReq {
		t.Fatal("ContainerOverride resources pointer shared")
	}

	hook := &HookJobSpec{
		Name:           "h",
		Image:          "img:h",
		Command:        []string{"sh"},
		Args:           []string{"-c", "echo"},
		Env:            []EnvVarOverride{*ev},
		EnvFrom:        []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "sec"}}}},
		TimeoutSeconds: i64Ptr(60),
		BackoffLimit:   i32Ptr(1),
	}
	if len(hook.DeepCopy().Command) != 1 || *hook.DeepCopy().TimeoutSeconds != 60 {
		t.Fatal("HookJobSpec not deep-copied")
	}

	hooks := &HooksSpec{PreProvision: []HookJobSpec{*hook}, PostTeardown: []HookJobSpec{*hook}}
	if len(hooks.DeepCopy().PostTeardown) != 1 {
		t.Fatal("HooksSpec not deep-copied")
	}

	pvcOverride := &PVCVolumeOverride{
		StorageClassName: strPtr("fast"),
		Size:             "1Gi",
		AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
	}
	if pvcOverride.DeepCopy().StorageClassName == pvcOverride.StorageClassName {
		t.Fatal("PVCVolumeOverride not deep-copied")
	}

	vo := &VolumeOverride{
		Name:          "data",
		Mode:          VolumeOverrideEmptyDir,
		EmptyDir:      &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
		PVC:           pvcOverride,
		ConfigMapName: "cm",
		SecretName:    "sec",
		VolumeSource:  &corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	if vo.DeepCopy().PVC == pvcOverride {
		t.Fatal("VolumeOverride not deep-copied")
	}

	splitEnv := &PostgresSplitEnvSpec{HostEnv: "PG_HOST", PortEnv: "PG_PORT", UserEnv: "PG_USER", PasswordEnv: "PG_PASS", DatabaseEnv: "PG_DB"}
	if splitEnv.DeepCopy().HostEnv != "PG_HOST" {
		t.Fatal("PostgresSplitEnvSpec not deep-copied")
	}

	pgDB := &PostgresDatabaseSpec{
		Name:                         "main",
		Mode:                         PostgresModeReflink,
		ClusterRef:                   "pg",
		AutoLatestSnapshot:           boolPtr(true),
		TerminateTemplateConnections: boolPtr(true),
		SeedTables:                   []string{"users"},
		MigrationTables:              []string{"schema_migrations"},
		EnvVarNames:                  []string{"DATABASE_URL"},
		SplitEnv:                     splitEnv,
		Services:                     []string{"api"},
	}
	if pgDB.DeepCopy().SplitEnv == splitEnv {
		t.Fatal("PostgresDatabaseSpec not deep-copied")
	}

	pgDBStatus := &PostgresDatabaseStatus{Name: "main", Database: "prev_main", Ready: true}
	if !pgDBStatus.DeepCopy().Ready {
		t.Fatal("PostgresDatabaseStatus not deep-copied")
	}

	pgSpec := &PostgresSpec{
		Enabled:         boolPtr(true),
		Mode:            PostgresModeReflink,
		ClusterRef:      "pg",
		SeedTables:      []string{"roles"},
		MigrationTables: []string{"alembic_version"},
		EnvVarNames:     []string{"DB_URL"},
		SplitEnv:        splitEnv,
		Databases:       []PostgresDatabaseSpec{*pgDB},
	}
	if len(pgSpec.DeepCopy().Databases) != 1 || pgSpec.DeepCopy().SplitEnv == splitEnv {
		t.Fatal("PostgresSpec not deep-copied")
	}

	redisSpec := &RedisSpec{
		Enabled:       boolPtr(true),
		Mode:          RedisModeEphemeral,
		Auth:          boolPtr(true),
		NetworkPolicy: boolPtr(true),
		EnvVarNames:   []string{"REDIS_URL"},
		AuthSecretRef: &corev1.LocalObjectReference{Name: "r-auth"},
		Resources:     resReq,
	}
	if redisSpec.DeepCopy().AuthSecretRef == redisSpec.AuthSecretRef {
		t.Fatal("RedisSpec not deep-copied")
	}

	routing := &RoutingSpec{
		Mode:               RoutingModeBoth,
		RandomHeaderValue:  boolPtr(true),
		ExtraHTTPRouteRefs: []string{"extra-rt"},
		UnifiedSubdomain:   boolPtr(true),
	}
	if len(routing.DeepCopy().ExtraHTTPRouteRefs) != 1 {
		t.Fatal("RoutingSpec not deep-copied")
	}

	svcOverride := &ServiceOverride{
		TargetService:        "api",
		Image:                "img:1",
		Containers:           []ContainerOverride{*co},
		UpdateInitContainers: boolPtr(true),
		EnvOverrides:         []EnvVarOverride{*ev},
		VolumeOverrides:      []VolumeOverride{*vo},
		ConfigMapOverrides:   []ConfigMapOverride{*cm},
		Resources:            resReq,
	}
	if len(svcOverride.DeepCopy().Containers) != 1 {
		t.Fatal("ServiceOverride not deep-copied")
	}

	cond := &PreviewCondition{Type: "Ready", Status: "True", LastTransitionTime: now}
	if cond.DeepCopy().Type != "Ready" {
		t.Fatal("PreviewCondition not deep-copied")
	}

	svcStatus := &ServiceStatus{TargetService: "api", Ready: true}
	if !svcStatus.DeepCopy().Ready {
		t.Fatal("ServiceStatus not deep-copied")
	}

	pe := &PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "staging"},
		Spec: PreviewEnvironmentSpec{
			BaseNamespace:         "staging",
			Services:              []ServiceOverride{*svcOverride},
			Routing:               routing,
			Postgres:              pgSpec,
			Redis:                 redisSpec,
			Hooks:                 hooks,
			EnvOverrides:          []EnvVarOverride{*ev},
			VolumeOverrides:       []VolumeOverride{*vo},
			ConfigMapOverrides:    []ConfigMapOverride{*cm},
			ExcludePodAnnotations: []string{"vault.hashicorp.com/*"},
			CloneNetworkPolicies:  boolPtr(true),
			Resources:             resReq,
		},
		Status: PreviewEnvironmentStatus{
			Phase:             PhaseReady,
			PostgresDatabases: []PostgresDatabaseStatus{*pgDBStatus},
			RedisDbIndex:      &dbIdx,
			LastDeployedAt:    &now,
			LastActiveAt:      &now,
			HookOutputKeys:    []string{"OUT"},
			CompletedHooks:    []string{"h"},
			Services:          []ServiceStatus{*svcStatus},
			Conditions:        []PreviewCondition{*cond},
		},
	}
	if pe.DeepCopyObject() == nil || pe.Spec.DeepCopy() == nil || pe.Status.DeepCopy() == nil {
		t.Fatal("PreviewEnvironment DeepCopy failed")
	}
	peList := &PreviewEnvironmentList{Items: []PreviewEnvironment{*pe}}
	if peList.DeepCopyObject() == nil {
		t.Fatal("PreviewEnvironmentList DeepCopyObject failed")
	}

	ps := &KladosPolicySpec{
		AllowedImageRegistries: []string{"ghcr.io/"},
		AllowedServices:        []string{"api"},
		DeniedServices:         []string{"iam"},
		AllowCrossNamespace:    boolPtr(false),
		AllowedPostgresModes:   []PostgresMode{PostgresModeReflink},
	}
	if ps.DeepCopy().AllowCrossNamespace == ps.AllowCrossNamespace {
		t.Fatal("KladosPolicySpec not deep-copied")
	}
	pol := &KladosPolicy{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "staging"}, Spec: *ps}
	if pol.DeepCopyObject() == nil {
		t.Fatal("KladosPolicy DeepCopyObject failed")
	}
	polList := &KladosPolicyList{Items: []KladosPolicy{*pol}}
	if polList.DeepCopyObject() == nil {
		t.Fatal("KladosPolicyList DeepCopyObject failed")
	}
	cpol := &KladosClusterPolicy{ObjectMeta: metav1.ObjectMeta{Name: "cp"}, Spec: *ps}
	if cpol.DeepCopyObject() == nil {
		t.Fatal("KladosClusterPolicy DeepCopyObject failed")
	}
	cpolList := &KladosClusterPolicyList{Items: []KladosClusterPolicy{*cpol}}
	if cpolList.DeepCopyObject() == nil {
		t.Fatal("KladosClusterPolicyList DeepCopyObject failed")
	}

	spw := &ServiceProfileWorkload{
		TargetService:        "api",
		Containers:           []ContainerOverride{*co},
		UpdateInitContainers: boolPtr(true),
		EnvOverrides:         []EnvVarOverride{*ev},
		VolumeOverrides:      []VolumeOverride{*vo},
		ConfigMapOverrides:   []ConfigMapOverride{*cm},
		Resources:            resReq,
	}
	if spw.DeepCopy().Resources == resReq {
		t.Fatal("ServiceProfileWorkload not deep-copied")
	}
	sps := &ServiceProfileSpec{
		Cloneable:              boolPtr(true),
		LockOverrides:          boolPtr(true),
		AllowedImageRegistries: []string{"ghcr.io/"},
		Workloads:              []ServiceProfileWorkload{*spw},
		Postgres:               pgSpec,
		Redis:                  redisSpec,
		Hooks:                  hooks,
	}
	if sps.DeepCopy().Postgres == pgSpec {
		t.Fatal("ServiceProfileSpec not deep-copied")
	}
	sp := &ServiceProfile{ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "staging"}, Spec: *sps}
	if sp.DeepCopyObject() == nil {
		t.Fatal("ServiceProfile DeepCopyObject failed")
	}
	spList := &ServiceProfileList{Items: []ServiceProfile{*sp}}
	if spList.DeepCopyObject() == nil {
		t.Fatal("ServiceProfileList DeepCopyObject failed")
	}
}

func TestHelperMethods(t *testing.T) {
	var nilPG *PostgresSpec
	if len(nilPG.EffectiveDatabases()) != 0 {
		t.Fatal("expected empty databases for nil")
	}
	disabledPG := &PostgresSpec{Enabled: boolPtr(false), ClusterRef: "pg"}
	if len(disabledPG.EffectiveDatabases()) != 0 {
		t.Fatal("expected empty databases for disabled")
	}
	emptyPG := &PostgresSpec{Enabled: boolPtr(true)}
	if len(emptyPG.EffectiveDatabases()) != 1 {
		t.Fatal("expected 1 default database when Enabled=true")
	}
	ephPG := &PostgresSpec{Enabled: boolPtr(true), Mode: PostgresModeEphemeralSchema}
	if len(ephPG.EffectiveDatabases()) != 1 {
		t.Fatal("expected 1 database for ephemeral-schema without clusterRef")
	}
	multiPG := &PostgresSpec{
		Enabled: boolPtr(true),
		Databases: []PostgresDatabaseSpec{
			{Name: "", ClusterRef: "c1"},
			{Name: "analytics", ClusterRef: "c2", Mode: PostgresModeShared},
		},
	}
	dbs := multiPG.EffectiveDatabases()
	if len(dbs) != 2 || dbs[0].Name != "db" || dbs[1].Mode != PostgresModeShared {
		t.Fatalf("unexpected EffectiveDatabases: %+v", dbs)
	}

	var nilRedis *RedisSpec
	if nilRedis.EffectiveMode() != RedisModeEphemeral {
		t.Fatal("nil redis should default to ephemeral")
	}
	if (&RedisSpec{ServiceRef: "redis-shared"}).EffectiveMode() != RedisModeLogicalDB {
		t.Fatal("redis with ServiceRef should default to logical-db")
	}
	if (&RedisSpec{Mode: RedisModeEphemeral, ServiceRef: "ignored"}).EffectiveMode() != RedisModeEphemeral {
		t.Fatal("explicit mode should win")
	}

	if (ServiceOverride{TargetService: "api"}).EffectiveServiceName() != "api" {
		t.Fatal("expected TargetService fallback")
	}
	if (ServiceOverride{TargetService: "api", ServiceName: "api-svc"}).EffectiveServiceName() != "api-svc" {
		t.Fatal("expected explicit ServiceName")
	}

	pe := &PreviewEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-9", Annotations: map[string]string{"klados.io/header-token": "tok-abc"}},
		Spec:       PreviewEnvironmentSpec{TargetService: "api", Image: "img:1"},
	}
	if pe.EffectiveHeaderValue() != "tok-abc" {
		t.Fatalf("expected annotation token, got %q", pe.EffectiveHeaderValue())
	}
	if pe.PreviewWorkloadName() != "api-pr-9" {
		t.Fatalf("PreviewWorkloadName = %q", pe.PreviewWorkloadName())
	}
	peNoTarget := &PreviewEnvironment{ObjectMeta: metav1.ObjectMeta{Name: "pr-empty"}}
	if len(peNoTarget.EffectiveServices()) != 0 {
		t.Fatal("expected 0 EffectiveServices")
	}
	if peNoTarget.PreviewWorkloadName() != "-pr-empty" {
		t.Fatalf("expected -pr-empty, got %q", peNoTarget.PreviewWorkloadName())
	}
}
