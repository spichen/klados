package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RoutingMode defines how preview traffic is routed to the ephemeral workload.
type RoutingMode string

const (
	RoutingModeHeader    RoutingMode = "header"
	RoutingModeSubdomain RoutingMode = "subdomain"
	RoutingModeBoth      RoutingMode = "both"
	// RoutingModeProxy routes preview subdomains through klados-proxy (share-ingress pattern),
	// injecting the preview header/baggage and forwarding through the real staging Gateway so
	// all external SecurityPolicy/WAF/JWT filters apply without cloning subdomain HTTPRoutes.
	RoutingModeProxy RoutingMode = "proxy"
)

// WorkloadKind selects the Kubernetes workload controller type to clone.
type WorkloadKind string

const (
	WorkloadKindDeployment  WorkloadKind = "Deployment"
	WorkloadKindStatefulSet WorkloadKind = "StatefulSet"
)

// PostgresMode defines how Postgres isolation is provisioned for a preview.
type PostgresMode string

// PostgresCopyMode defines how an ephemeral-schema Postgres branch initializes its schema/data.
type PostgresCopyMode string

const (
	PostgresCopyModeEmpty  PostgresCopyMode = "empty"
	PostgresCopyModeSchema PostgresCopyMode = "schema"
	PostgresCopyModeData   PostgresCopyMode = "data"
)

const (
	PostgresModeReflink         PostgresMode = "pg18-reflink"
	PostgresModeSnapshotClone   PostgresMode = "snapshot-clone"
	PostgresModeEphemeralSchema PostgresMode = "ephemeral-schema"
	PostgresModeShared          PostgresMode = "shared"
)

// RedisMode defines how Redis isolation is provisioned for a preview.
type RedisMode string

const (
	RedisModeEphemeral RedisMode = "ephemeral"
	RedisModeLogicalDB RedisMode = "logical-db"
)

// PreviewPhase represents the lifecycle phase of a PreviewEnvironment.
type PreviewPhase string

const (
	PhasePending      PreviewPhase = "Pending"
	PhaseProvisioning PreviewPhase = "Provisioning"
	PhaseReady        PreviewPhase = "Ready"
	PhaseSleeping     PreviewPhase = "Sleeping"
	PhaseFailed       PreviewPhase = "Failed"
	PhaseTerminating  PreviewPhase = "Terminating"
)

// VolumeOverrideMode defines how a baseline volume is isolated or replaced.
type VolumeOverrideMode string

const (
	VolumeOverrideEmptyDir     VolumeOverrideMode = "emptyDir"
	VolumeOverrideEphemeralPVC VolumeOverrideMode = "ephemeralPVC"
	VolumeOverrideSubPath      VolumeOverrideMode = "subPath"
	VolumeOverrideConfigMap    VolumeOverrideMode = "configMap"
	VolumeOverrideSecret       VolumeOverrideMode = "secret"
	VolumeOverrideReplace      VolumeOverrideMode = "replace"
)

// RoutingSpec configures Gateway API HTTPRoute generation for the preview.
type RoutingSpec struct {
	// Mode controls whether routing uses HTTP headers, subdomains, or both.
	// Defaults to "both".
	// +optional
	Mode RoutingMode `json:"mode,omitempty"`

	// HeaderName is the HTTP header matched for header-based routing.
	// Defaults to "x-preview-id".
	// +optional
	HeaderName string `json:"headerName,omitempty"`

	// HeaderValue is the header value matched for header-based routing.
	// Defaults to metadata.name (unless RandomHeaderValue is true).
	// +optional
	HeaderValue string `json:"headerValue,omitempty"`

	// UseBaggage matches and propagates the preview routing token via the standard W3C "baggage" header
	// (e.g. "baggage: klados-preview=<token>") using Gateway API RegularExpression header matching,
	// enabling automatic propagation with OpenTelemetry SDKs.
	// +optional
	UseBaggage bool `json:"useBaggage,omitempty"`

	// BaggageKey is the W3C baggage member key used when UseBaggage is true.
	// Defaults to "klados-preview".
	// +optional
	BaggageKey string `json:"baggageKey,omitempty"`

	// RandomHeaderValue generates a cryptographically random token for the routing header value
	// instead of using the guessable preview name (persisted across reconciles).
	// Defaults to true when HeaderValue is omitted (S3).
	// +optional
	RandomHeaderValue *bool `json:"randomHeaderValue,omitempty"`

	// ExtraHTTPRouteRefs lists additional baseline HTTPRoutes whose rules should also be mounted
	// on the preview subdomain hostname (routing unswapped backends to staging so e.g. /api works
	// on a web-only preview subdomain) (R8).
	// +optional
	ExtraHTTPRouteRefs []string `json:"extraHttpRouteRefs,omitempty"`

	// BaseDomain is the base domain used for subdomain routing (e.g. staging.example.com).
	// +optional
	BaseDomain string `json:"baseDomain,omitempty"`

	// ProxyBaseDomain is the wildcard base domain served by klados-proxy in "proxy" routing mode
	// (e.g. preview.staging.example.com -> https://<preview>.preview.staging.example.com).
	// Defaults to BaseDomain when omitted in proxy mode.
	// +optional
	ProxyBaseDomain string `json:"proxyBaseDomain,omitempty"`

	// Scheme overrides the URL scheme ("http" or "https") reported in status.previewUrl.
	// When omitted, Klados derives it from the parent Gateway listener (defaulting to "https").
	// +optional
	Scheme string `json:"scheme,omitempty"`

	// UnifiedSubdomain routes all swapped services under one preview hostname (<subdomainPrefix>.<baseDomain>)
	// preserving all baseline paths, filters, and unswapped backends on that origin.
	// When unset, defaults to true whenever multiple services share a baseline HTTPRoute.
	// +optional
	UnifiedSubdomain *bool `json:"unifiedSubdomain,omitempty"`

	// SubdomainPrefix sets the hostname prefix (<prefix>.<baseDomain>) in unified subdomain mode.
	// Defaults to metadata.name.
	// +optional
	SubdomainPrefix string `json:"subdomainPrefix,omitempty"`

	// HTTPRouteRef is the name of the existing Gateway API HTTPRoute in baseNamespace to clone rules from
	// for single-service previews (or as a fallback when a ServiceOverride omits httpRouteRef).
	// +optional
	HTTPRouteRef string `json:"httpRouteRef,omitempty"`

	// RewriteServiceURLs rewrites plain-value environment variables in preview pods that reference
	// swapped baseline services (e.g. http://<svc> or <svc>.<ns>.svc) to point directly at the
	// preview Service, enabling service-to-service preview routing without a GAMMA mesh.
	// +optional
	RewriteServiceURLs bool `json:"rewriteServiceUrls,omitempty"`

	// HTTPRouteOverrides overrides or supplies Gateway API HTTPRoute rules from a PR Helm/manifest diff
	// when generating preview header and subdomain HTTPRoutes (never mutates baseline HTTPRoutes).
	// +optional
	HTTPRouteOverrides []HTTPRouteOverride `json:"httpRouteOverrides,omitempty"`
}

// PostgresSplitEnvSpec configures individual environment variable names for split Postgres connection fields.
type PostgresSplitEnvSpec struct {
	// +optional
	HostEnv string `json:"hostEnv,omitempty"`
	// +optional
	PortEnv string `json:"portEnv,omitempty"`
	// +optional
	UserEnv string `json:"userEnv,omitempty"`
	// +optional
	PasswordEnv string `json:"passwordEnv,omitempty"`
	// +optional
	DatabaseEnv string `json:"databaseEnv,omitempty"`
}

// PostgresDatabaseSpec configures one isolated PostgreSQL database (or ephemeral cluster) within a preview.
type PostgresDatabaseSpec struct {
	// Name is a logical identifier for this database entry (used for naming jobs/clusters/secrets when multiple DBs exist).
	// Defaults to TemplateDatabase or "default".
	// +optional
	Name string `json:"name,omitempty"`

	// Mode overrides the top-level PostgresSpec.Mode for this database.
	// +optional
	Mode PostgresMode `json:"mode,omitempty"`

	// ClusterRef is the name of the source CloudNativePG Cluster in baseNamespace.
	// Defaults to top-level PostgresSpec.ClusterRef.
	// +optional
	ClusterRef string `json:"clusterRef,omitempty"`

	// SourceSnapshotRef is an optional pre-existing VolumeSnapshot to clone from in snapshot-clone mode.
	// +optional
	SourceSnapshotRef string `json:"sourceSnapshotRef,omitempty"`

	// SourceWALSnapshotRef is an optional pre-existing VolumeSnapshot for a separate WAL volume in snapshot-clone mode.
	// +optional
	SourceWALSnapshotRef string `json:"sourceWalSnapshotRef,omitempty"`

	// AutoLatestSnapshot automatically selects the newest readyToUse VolumeSnapshot labeled
	// cnpg.io/cluster=<clusterRef> in snapshot-clone mode when SourceSnapshotRef is empty.
	// +optional
	AutoLatestSnapshot *bool `json:"autoLatestSnapshot,omitempty"`

	// SnapshotWaitTimeout bounds how long AutoLatestSnapshot waits for a ready VolumeSnapshot before failing.
	// Defaults to "2m".
	// +optional
	SnapshotWaitTimeout string `json:"snapshotWaitTimeout,omitempty"`

	// TemplateDatabase is the source database to clone in pg18-reflink mode (or target DB name in snapshot/shared modes).
	// Defaults to "staging".
	// +optional
	TemplateDatabase string `json:"templateDatabase,omitempty"`

	// TerminateTemplateConnections terminates active sessions on TemplateDatabase before running CREATE DATABASE ... TEMPLATE.
	// Off by default so staging connections are never terminated unexpectedly.
	// +optional
	TerminateTemplateConnections *bool `json:"terminateTemplateConnections,omitempty"`

	// CopyMode selects how "ephemeral-schema" mode initializes the database: "empty" (migrations build schema),
	// "schema" (pg_dump --schema-only from ClusterRef), or "data" (pg_dump schema + data, optionally filtered by SeedTables).
	// Defaults to "schema" when ClusterRef is set, or "empty" when ClusterRef is empty.
	// +optional
	CopyMode PostgresCopyMode `json:"copyMode,omitempty"`

	// SeedTables optionally restricts table data copied when CopyMode is "data" in ephemeral-schema mode.
	// +optional
	SeedTables []string `json:"seedTables,omitempty"`

	// MigrationTables lists extra migration history tables whose rows should always be copied
	// in ephemeral-schema "schema" mode (in addition to auto-detected standard migration tables) (P16).
	// +optional
	MigrationTables []string `json:"migrationTables,omitempty"`

	// EnvVarName is the primary environment variable injected into preview pods with the connection URL.
	// Defaults to "DATABASE_URL" when SplitEnv is unset.
	// +optional
	EnvVarName string `json:"envVarName,omitempty"`

	// EnvVarNames injects the same connection URL into additional environment variable names.
	// +optional
	EnvVarNames []string `json:"envVarNames,omitempty"`

	// SplitEnv injects host, port, user, password, and database name into separate environment variables.
	// +optional
	SplitEnv *PostgresSplitEnvSpec `json:"splitEnv,omitempty"`

	// Services restricts injection of this database's env vars to the listed targetService names.
	// When empty, injected into all swapped services in the preview.
	// +optional
	Services []string `json:"services,omitempty"`
}

// PostgresSpec configures CloudNativePG database branching for the preview.
type PostgresSpec struct {
	// Enabled toggles Postgres provisioning. Defaults to true when ClusterRef or Databases is set.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Mode selects the branching strategy: pg18-reflink, snapshot-clone, or shared.
	// Defaults to "pg18-reflink".
	// +optional
	Mode PostgresMode `json:"mode,omitempty"`

	// ClusterRef is the name of the source CloudNativePG Cluster in baseNamespace.
	// +optional
	ClusterRef string `json:"clusterRef,omitempty"`

	// SourceSnapshotRef is an optional pre-existing VolumeSnapshot to clone from in snapshot-clone mode.
	// +optional
	SourceSnapshotRef string `json:"sourceSnapshotRef,omitempty"`

	// SourceWALSnapshotRef is an optional pre-existing VolumeSnapshot for a separate WAL volume in snapshot-clone mode.
	// +optional
	SourceWALSnapshotRef string `json:"sourceWalSnapshotRef,omitempty"`

	// AutoLatestSnapshot automatically selects the newest readyToUse VolumeSnapshot labeled
	// cnpg.io/cluster=<clusterRef> in snapshot-clone mode when SourceSnapshotRef is empty.
	// +optional
	AutoLatestSnapshot bool `json:"autoLatestSnapshot,omitempty"`

	// SnapshotWaitTimeout bounds how long AutoLatestSnapshot waits for a ready VolumeSnapshot before failing.
	// Defaults to "2m".
	// +optional
	SnapshotWaitTimeout string `json:"snapshotWaitTimeout,omitempty"`

	// TemplateDatabase is the source database to clone in pg18-reflink mode.
	// Defaults to "staging".
	// +optional
	TemplateDatabase string `json:"templateDatabase,omitempty"`

	// TerminateTemplateConnections terminates active sessions on TemplateDatabase before cloning.
	// +optional
	TerminateTemplateConnections bool `json:"terminateTemplateConnections,omitempty"`

	// CopyMode selects how "ephemeral-schema" mode initializes databases: "empty", "schema", or "data".
	// +optional
	CopyMode PostgresCopyMode `json:"copyMode,omitempty"`

	// Image overrides the container image used for the ephemeral Postgres pod in "ephemeral-schema" mode.
	// Defaults to "postgres:18-alpine".
	// +optional
	Image string `json:"image,omitempty"`

	// Resources overrides CPU/memory requests and limits for the ephemeral Postgres pod in "ephemeral-schema" mode.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// SeedTables optionally restricts table data copied when CopyMode is "data" in ephemeral-schema mode.
	// +optional
	SeedTables []string `json:"seedTables,omitempty"`

	// MigrationTables lists extra migration history tables whose rows should always be copied
	// in ephemeral-schema "schema" mode (in addition to auto-detected standard migration tables) (P16).
	// +optional
	MigrationTables []string `json:"migrationTables,omitempty"`

	// EnvVarName is the environment variable injected into preview pods.
	// Defaults to "DATABASE_URL".
	// +optional
	EnvVarName string `json:"envVarName,omitempty"`

	// EnvVarNames injects the same connection URL into additional environment variable names.
	// +optional
	EnvVarNames []string `json:"envVarNames,omitempty"`

	// SplitEnv injects host, port, user, password, and database name into separate environment variables.
	// +optional
	SplitEnv *PostgresSplitEnvSpec `json:"splitEnv,omitempty"`

	// Databases configures multiple Postgres databases (potentially across multiple CNPG clusters)
	// and maps them to specific preview services.
	// +optional
	Databases []PostgresDatabaseSpec `json:"databases,omitempty"`
}

// IsEnabled returns whether Postgres provisioning is enabled.
func (p *PostgresSpec) IsEnabled() bool {
	if p == nil {
		return false
	}
	if p.Enabled == nil {
		return p.ClusterRef != "" || len(p.Databases) > 0 || p.Mode == PostgresModeEphemeralSchema
	}
	return *p.Enabled
}

// EffectiveDatabases returns the normalized list of database configs, inheriting top-level defaults.
func (p *PostgresSpec) EffectiveDatabases() []PostgresDatabaseSpec {
	if p == nil || !p.IsEnabled() {
		return nil
	}
	if len(p.Databases) == 0 {
		autoSnap := p.AutoLatestSnapshot
		termConn := p.TerminateTemplateConnections
		return []PostgresDatabaseSpec{
			{
				Name:                         "",
				Mode:                         p.Mode,
				ClusterRef:                   p.ClusterRef,
				SourceSnapshotRef:            p.SourceSnapshotRef,
				SourceWALSnapshotRef:         p.SourceWALSnapshotRef,
				AutoLatestSnapshot:           &autoSnap,
				SnapshotWaitTimeout:          p.SnapshotWaitTimeout,
				TemplateDatabase:             p.TemplateDatabase,
				TerminateTemplateConnections: &termConn,
				CopyMode:                     p.CopyMode,
				SeedTables:                   append([]string(nil), p.SeedTables...),
				MigrationTables:              append([]string(nil), p.MigrationTables...),
				EnvVarName:                   p.EnvVarName,
				EnvVarNames:                  append([]string(nil), p.EnvVarNames...),
				SplitEnv:                     p.SplitEnv.DeepCopy(),
			},
		}
	}

	out := make([]PostgresDatabaseSpec, len(p.Databases))
	for i, d := range p.Databases {
		entry := *d.DeepCopy()
		if entry.Mode == "" {
			entry.Mode = p.Mode
		}
		if entry.ClusterRef == "" {
			entry.ClusterRef = p.ClusterRef
		}
		if entry.TemplateDatabase == "" && p.TemplateDatabase != "" {
			entry.TemplateDatabase = p.TemplateDatabase
		}
		if entry.SnapshotWaitTimeout == "" {
			entry.SnapshotWaitTimeout = p.SnapshotWaitTimeout
		}
		if entry.CopyMode == "" {
			entry.CopyMode = p.CopyMode
		}
		if len(entry.SeedTables) == 0 && len(p.SeedTables) > 0 {
			entry.SeedTables = append([]string(nil), p.SeedTables...)
		}
		if len(entry.MigrationTables) == 0 && len(p.MigrationTables) > 0 {
			entry.MigrationTables = append([]string(nil), p.MigrationTables...)
		}
		if entry.AutoLatestSnapshot == nil {
			v := p.AutoLatestSnapshot
			entry.AutoLatestSnapshot = &v
		}
		if entry.TerminateTemplateConnections == nil {
			v := p.TerminateTemplateConnections
			entry.TerminateTemplateConnections = &v
		}
		if entry.Name == "" {
			if entry.TemplateDatabase != "" {
				entry.Name = entry.TemplateDatabase
			} else {
				entry.Name = "db"
			}
		}
		out[i] = entry
	}
	return out
}

// RedisSpec configures Redis isolation for the preview (ephemeral pod or logical DB lease).
type RedisSpec struct {
	// Enabled toggles Redis provisioning. Defaults to true when Mode is "ephemeral" or ServiceRef is set.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Mode selects the isolation strategy: "ephemeral" (dedicated redis pod per preview, recommended for
	// BullMQ, Streams, and Pub/Sub) or "logical-db" (shared standalone Redis logical DB lease; not compatible with Redis Cluster).
	// Defaults to "ephemeral" (or "logical-db" when ServiceRef is set without Mode).
	// +optional
	Mode RedisMode `json:"mode,omitempty"`

	// Image is the container image used in "ephemeral" mode. Defaults to "redis:7-alpine".
	// +optional
	Image string `json:"image,omitempty"`

	// ServiceRef is the Kubernetes Service name for the standalone Redis instance (logical-db mode).
	// +optional
	ServiceRef string `json:"serviceRef,omitempty"`

	// Port is the Redis service port. Defaults to 6379.
	// +optional
	Port int32 `json:"port,omitempty"`

	// MaxDbIndex is the highest logical DB index that can be leased (1..MaxDbIndex; 0 is reserved for baseline).
	// Defaults to 63.
	// +optional
	MaxDbIndex int32 `json:"maxDbIndex,omitempty"`

	// EnvVarName is the primary environment variable injected into preview pods.
	// Defaults to "REDIS_URL".
	// +optional
	EnvVarName string `json:"envVarName,omitempty"`

	// EnvVarNames injects the same Redis connection URL into additional environment variable names
	// (e.g. JOBS_REDIS_URL).
	// +optional
	EnvVarNames []string `json:"envVarNames,omitempty"`

	// AuthSecretRef references a Secret in baseNamespace holding credentials for shared Redis (logical-db mode).
	// +optional
	AuthSecretRef *corev1.LocalObjectReference `json:"authSecretRef,omitempty"`

	// PasswordKey is the key in AuthSecretRef containing the Redis password. Defaults to "password".
	// +optional
	PasswordKey string `json:"passwordKey,omitempty"`

	// UsernameKey is an optional key in AuthSecretRef containing the Redis ACL username.
	// +optional
	UsernameKey string `json:"usernameKey,omitempty"`

	// TLS enables TLS (rediss://) when connecting to shared Redis in logical-db mode.
	// +optional
	TLS bool `json:"tls,omitempty"`

	// TLSInsecureSkipVerify skips TLS certificate verification for shared Redis in logical-db mode.
	// +optional
	TLSInsecureSkipVerify bool `json:"tlsInsecureSkipVerify,omitempty"`

	// Auth enables per-preview generated password authentication (--requirepass) in ephemeral mode.
	// Defaults to true.
	// +optional
	Auth *bool `json:"auth,omitempty"`

	// NetworkPolicy creates a NetworkPolicy isolating ephemeral Redis pods to pods of this preview.
	// Defaults to true.
	// +optional
	NetworkPolicy *bool `json:"networkPolicy,omitempty"`

	// Resources overrides CPU/memory requests and limits for the ephemeral Redis container.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// MaxMemory sets Redis --maxmemory in ephemeral mode (e.g. "192mb").
	// +optional
	MaxMemory string `json:"maxMemory,omitempty"`

	// MaxMemoryPolicy sets Redis --maxmemory-policy in ephemeral mode (e.g. "noeviction", "allkeys-lru").
	// Defaults to "noeviction".
	// +optional
	MaxMemoryPolicy string `json:"maxMemoryPolicy,omitempty"`

	// ExtraArgs appends additional arguments to redis-server in ephemeral mode.
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`
}

// EffectiveMode returns the Redis isolation mode, defaulting to ephemeral (unless ServiceRef is explicitly set without Mode).
func (r *RedisSpec) EffectiveMode() RedisMode {
	if r == nil {
		return RedisModeEphemeral
	}
	if r.Mode != "" {
		return r.Mode
	}
	if r.ServiceRef != "" {
		return RedisModeLogicalDB
	}
	return RedisModeEphemeral
}

// EffectiveAuth returns whether ephemeral Redis authentication is enabled (defaults to true).
func (r *RedisSpec) EffectiveAuth() bool {
	if r == nil || r.Auth == nil {
		return true
	}
	return *r.Auth
}

// EffectiveNetworkPolicy returns whether ephemeral Redis NetworkPolicy isolation is enabled (defaults to true).
func (r *RedisSpec) EffectiveNetworkPolicy() bool {
	if r == nil || r.NetworkPolicy == nil {
		return true
	}
	return *r.NetworkPolicy
}

// IsEnabled returns whether Redis provisioning is enabled.
func (r *RedisSpec) IsEnabled() bool {
	if r == nil {
		return false
	}
	if r.Enabled == nil {
		return r.Mode == RedisModeEphemeral || r.ServiceRef != ""
	}
	return *r.Enabled
}

// EnvVarOverride represents an environment variable override (plain value, valueFrom, or removal).
type EnvVarOverride struct {
	Name string `json:"name"`
	// +optional
	Value string `json:"value,omitempty"`
	// +optional
	ValueFrom *corev1.EnvVarSource `json:"valueFrom,omitempty"`
	// Remove unsets the environment variable from the container when true.
	// +optional
	Remove bool `json:"remove,omitempty"`
}

// PVCVolumeOverride configures a per-preview PersistentVolumeClaim created for a volume override.
type PVCVolumeOverride struct {
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
	// Size is a Kubernetes quantity string (e.g. "1Gi"). Defaults to "1Gi".
	// +optional
	Size string `json:"size,omitempty"`
	// AccessModes defaults to [ReadWriteOnce].
	// +optional
	AccessModes []corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`
	// SharedName makes every ephemeralPVC override in the preview with the same sharedName mount one PVC,
	// for services that exchange files through a volume. Set the same size, storage class and access modes
	// on each, with ReadWriteMany when the pods can run on different nodes.
	// +optional
	SharedName string `json:"sharedName,omitempty"`
}

// VolumeOverride isolates or replaces a baseline Pod volume for a preview workload.
type VolumeOverride struct {
	// Name is the volume name in the baseline PodSpec to override.
	Name string `json:"name"`

	// Mode selects how the volume is isolated: emptyDir, ephemeralPVC, subPath, configMap, secret, or replace.
	Mode VolumeOverrideMode `json:"mode"`

	// EmptyDir configures the emptyDir volume when Mode is "emptyDir".
	// +optional
	EmptyDir *corev1.EmptyDirVolumeSource `json:"emptyDir,omitempty"`

	// PVC configures a per-preview PVC when Mode is "ephemeralPVC".
	// +optional
	PVC *PVCVolumeOverride `json:"pvc,omitempty"`

	// SubPathPrefix prefixes VolumeMount.SubPath with "<subPathPrefix>/<previewName>" (or "<previewName>") when Mode is "subPath".
	// +optional
	SubPathPrefix string `json:"subPathPrefix,omitempty"`

	// ConfigMapName replaces the volume with the specified ConfigMap when Mode is "configMap".
	// +optional
	ConfigMapName string `json:"configMapName,omitempty"`

	// SecretName replaces the volume with the specified Secret when Mode is "secret".
	// +optional
	SecretName string `json:"secretName,omitempty"`

	// VolumeSource provides a full corev1.VolumeSource replacement when Mode is "replace".
	// +optional
	VolumeSource *corev1.VolumeSource `json:"volumeSource,omitempty"`
}

// ConfigMapOverride clones a baseline ConfigMap with overridden data keys into a per-preview ConfigMap
// and rewires all volume, envFrom, and configMapKeyRef references in the preview pod.
type ConfigMapOverride struct {
	// Name is the name of the baseline ConfigMap in baseNamespace (or a new ConfigMap name from a PR manifest).
	Name string `json:"name"`

	// Data contains keys to add or override in the per-preview cloned ConfigMap.
	// +optional
	Data map[string]string `json:"data,omitempty"`

	// RemoveKeys deletes the listed keys from the cloned baseline ConfigMap.
	// +optional
	RemoveKeys []string `json:"removeKeys,omitempty"`
}

// ContainerOverride overrides image, env vars, or resources for a specific container or initContainer.
type ContainerOverride struct {
	// Name is the container or initContainer name in the baseline PodSpec.
	Name string `json:"name"`
	// +optional
	Image string `json:"image,omitempty"`
	// +optional
	EnvOverrides []EnvVarOverride `json:"envOverrides,omitempty"`
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
}

// HookJobSpec defines a Kubernetes Job run during preview provisioning or teardown.
type HookJobSpec struct {
	// Name uniquely identifies this hook within its phase.
	Name string `json:"name"`

	// Image is the container image to run for the hook Job.
	Image string `json:"image"`

	// +optional
	Command []string `json:"command,omitempty"`
	// +optional
	Args []string `json:"args,omitempty"`
	// +optional
	Env []EnvVarOverride `json:"env,omitempty"`
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
	// TokenAudience mounts a token for the hook's ServiceAccount with this audience at
	// /var/run/secrets/klados/token. Only hooks defined in a ServiceProfile may set it.
	// +optional
	TokenAudience string `json:"tokenAudience,omitempty"`
	// TimeoutSeconds sets activeDeadlineSeconds on the hook Job. Defaults to 300.
	// +optional
	TimeoutSeconds *int64 `json:"timeoutSeconds,omitempty"`
	// BackoffLimit sets backoffLimit on the hook Job. Defaults to 2.
	// +optional
	BackoffLimit *int32 `json:"backoffLimit,omitempty"`
	// ContinueOnFailure allows teardown (or provision) to proceed even if this hook Job fails.
	// +optional
	ContinueOnFailure bool `json:"continueOnFailure,omitempty"`
	// RunPolicy controls whether preProvision hooks run "Once" (default) or "OnUpdate" (every spec generation).
	// +optional
	RunPolicy string `json:"runPolicy,omitempty"`
}

// HooksSpec configures lifecycle hook Jobs for integrating external systems (e.g. object storage, Vault, IAM, external control planes).
type HooksSpec struct {
	// PreProvision Jobs run after Postgres/Redis secrets are ready and before preview workloads are created.
	// +optional
	PreProvision []HookJobSpec `json:"preProvision,omitempty"`

	// PostTeardown Jobs run during finalizer teardown before preview Secrets, Postgres, and Redis are deleted.
	// +optional
	PostTeardown []HookJobSpec `json:"postTeardown,omitempty"`
}

// ServiceOverride describes one baseline workload to swap inside a PreviewEnvironment.
type ServiceOverride struct {
	// TargetService is the name of the baseline Deployment, StatefulSet, or ServiceProfile to swap.
	TargetService string `json:"targetService"`

	// ProfileRef optionally names a platform-owned ServiceProfile in baseNamespace to expand and enforce.
	// When omitted, Klados automatically checks for a ServiceProfile named TargetService.
	// +optional
	ProfileRef string `json:"profileRef,omitempty"`

	// WorkloadKind selects "Deployment" or "StatefulSet". When empty, Klados checks Deployment first then StatefulSet.
	// +optional
	WorkloadKind WorkloadKind `json:"workloadKind,omitempty"`

	// ServiceName optionally specifies the baseline Kubernetes Service name if it differs from TargetService.
	// Baseline Services are optional for worker workloads that have no HTTPRoute or MeshRouting.
	// +optional
	ServiceName string `json:"serviceName,omitempty"`

	// Image is the optional container image tag or digest built for the PR/MR.
	// When omitted, the cloned preview workload inherits the baseline workload's current container image.
	// +optional
	Image string `json:"image,omitempty"`

	// ContainerName optionally selects the primary container to replace in multi-container pods.
	// +optional
	ContainerName string `json:"containerName,omitempty"`

	// Containers allows overriding images, env vars, and resources on multiple containers or initContainers in one pod.
	// +optional
	Containers []ContainerOverride `json:"containers,omitempty"`

	// UpdateInitContainers controls whether initContainers using the baseline image receive the preview image and env vars.
	// Defaults to true so schema migration init containers run with the PR's image against the preview database.
	// +optional
	UpdateInitContainers *bool `json:"updateInitContainers,omitempty"`

	// HTTPRouteRef is the existing Gateway API HTTPRoute in baseNamespace to clone preview rules from.
	// +optional
	HTTPRouteRef string `json:"httpRouteRef,omitempty"`

	// MeshRouting enables east-west Gateway API Mesh (GAMMA) routing by creating an HTTPRoute
	// whose parentRef targets the baseline ClusterIP Service.
	// +optional
	MeshRouting bool `json:"meshRouting,omitempty"`

	// SubdomainPrefix optionally sets the subdomain label (<prefix>.<baseDomain>).
	// +optional
	SubdomainPrefix string `json:"subdomainPrefix,omitempty"`

	// EnvOverrides injects per-service environment variables (merged on top of top-level envOverrides).
	// +optional
	EnvOverrides []EnvVarOverride `json:"envOverrides,omitempty"`

	// VolumeOverrides isolates or replaces baseline volumes for this service (merged with top-level volumeOverrides).
	// +optional
	VolumeOverrides []VolumeOverride `json:"volumeOverrides,omitempty"`

	// ConfigMapOverrides clones baseline ConfigMaps with modified keys for this service (merged with top-level configMapOverrides).
	// +optional
	ConfigMapOverrides []ConfigMapOverride `json:"configMapOverrides,omitempty"`

	// SecretOverrides clones baseline Secrets with modified keys for this service (merged with top-level secretOverrides).
	// +optional
	SecretOverrides []SecretOverride `json:"secretOverrides,omitempty"`

	// Resources overrides CPU/memory requests and limits for the target container.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// Manifest carries structured Helm/manifest diff overrides (PodSpec Strategic Merge Patch,
	// pod annotations, Service port overrides, or a brand-new PR workload definition).
	// +optional
	Manifest *ServiceManifestOverride `json:"manifest,omitempty"`

	// Dev enables local hot-reload development for this workload ("tunnel" stub pod or "sync" sidecar).
	// +optional
	Dev *ServiceDevSpec `json:"dev,omitempty"`
}

// EffectiveServiceName returns the baseline Kubernetes Service name for this override.
func (s ServiceOverride) EffectiveServiceName() string {
	if s.ServiceName != "" {
		return s.ServiceName
	}
	return s.TargetService
}

// EffectiveUpdateInitContainers returns whether init containers should inherit the preview image & env (default true).
func (s ServiceOverride) EffectiveUpdateInitContainers() bool {
	if s.UpdateInitContainers == nil {
		return true
	}
	return *s.UpdateInitContainers
}

// PreviewEnvironmentSpec defines the desired state of PreviewEnvironment.
type PreviewEnvironmentSpec struct {
	// BaseNamespace is the namespace containing the baseline staging workloads.
	BaseNamespace string `json:"baseNamespace"`

	// TargetService is the name of the baseline Deployment/StatefulSet to swap (single-service shorthand).
	// Ignored when Services is non-empty.
	// +optional
	TargetService string `json:"targetService,omitempty"`

	// Image is the container image tag or digest built for the PR or branch (single-service shorthand).
	// Ignored when Services is non-empty.
	// +optional
	Image string `json:"image,omitempty"`

	// ContainerName optionally selects the container to replace in multi-container pods (single-service shorthand).
	// +optional
	ContainerName string `json:"containerName,omitempty"`

	// Services lists one or more baseline services to swap in this preview environment (ideal for Nx monorepo MRs).
	// +optional
	Services []ServiceOverride `json:"services,omitempty"`

	// Routing configures how incoming HTTP traffic is routed to this preview.
	// +optional
	Routing *RoutingSpec `json:"routing,omitempty"`

	// Postgres configures CloudNativePG database isolation.
	// +optional
	Postgres *PostgresSpec `json:"postgres,omitempty"`

	// Redis configures Redis isolation (ephemeral pod or logical DB lease).
	// +optional
	Redis *RedisSpec `json:"redis,omitempty"`

	// EphemeralServices defines reusable per-preview ephemeral stateful dependencies
	// (e.g. OpenBao with Declarative Self-Init, HashiCorp Vault, MinIO, Kafka, MongoDB).
	// +optional
	EphemeralServices []EphemeralServiceSpec `json:"ephemeralServices,omitempty"`

	// ExternalSecrets configures External Secrets Operator (ESO) SecretStore & ExternalSecret branching
	// with automatic preview pod Secret rewiring.
	// +optional
	ExternalSecrets *ExternalSecretsSpec `json:"externalSecrets,omitempty"`

	// TTL is a Go duration string (e.g. "24h", "2h30m") before automatic deletion.
	// Defaults to "24h".
	// +optional
	TTL string `json:"ttl,omitempty"`

	// IdleSleepAfter is a Go duration string (e.g. "30m") after which an inactive preview's workloads
	// are automatically scaled to 0 replicas (woken on demand by klados-proxy or klados renew).
	// +optional
	IdleSleepAfter string `json:"idleSleepAfter,omitempty"`

	// EnvOverrides injects additional environment variables into all preview workloads.
	// +optional
	EnvOverrides []EnvVarOverride `json:"envOverrides,omitempty"`

	// VolumeOverrides isolates or replaces baseline volumes across all preview workloads.
	// +optional
	VolumeOverrides []VolumeOverride `json:"volumeOverrides,omitempty"`

	// ConfigMapOverrides clones baseline ConfigMaps with modified keys across all preview workloads.
	// +optional
	ConfigMapOverrides []ConfigMapOverride `json:"configMapOverrides,omitempty"`

	// SecretOverrides clones baseline Secrets with modified keys across all preview workloads.
	// +optional
	SecretOverrides []SecretOverride `json:"secretOverrides,omitempty"`

	// Resources sets default CPU/memory resource overrides for preview containers.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// CloneNetworkPolicies clones baseline NetworkPolicies matching cloned workloads so preview pods
	// retain both network protection and access to downstream dependencies. Defaults to true.
	// +optional
	CloneNetworkPolicies *bool `json:"cloneNetworkPolicies,omitempty"`

	// ExcludePodAnnotations lists additional pod template annotation keys or prefixes (ending in "*")
	// to strip when copying baseline pod annotations.
	// +optional
	ExcludePodAnnotations []string `json:"excludePodAnnotations,omitempty"`

	// Hooks configures preProvision and postTeardown Jobs for external systems.
	// +optional
	Hooks *HooksSpec `json:"hooks,omitempty"`
}

// EffectiveCloneNetworkPolicies returns whether NetworkPolicy cloning is enabled (defaults to true).
func (s *PreviewEnvironmentSpec) EffectiveCloneNetworkPolicies() bool {
	if s == nil || s.CloneNetworkPolicies == nil {
		return true
	}
	return *s.CloneNetworkPolicies
}

// PreviewCondition describes the state of a sub-component of the PreviewEnvironment.
type PreviewCondition struct {
	Type               string      `json:"type"`
	Status             string      `json:"status"`
	Reason             string      `json:"reason,omitempty"`
	Message            string      `json:"message,omitempty"`
	LastTransitionTime metav1.Time `json:"lastTransitionTime,omitempty"`
}

// PostgresDatabaseStatus reports status for a single provisioned Postgres database.
type PostgresDatabaseStatus struct {
	Name       string       `json:"name,omitempty"`
	Mode       PostgresMode `json:"mode,omitempty"`
	ClusterRef string       `json:"clusterRef,omitempty"`
	Database   string       `json:"database,omitempty"`
	Role       string       `json:"role,omitempty"`
	CopyMethod string       `json:"copyMethod,omitempty"`
	Ready      bool         `json:"ready"`
	Message    string       `json:"message,omitempty"`
}

// ServiceStatus tracks the live state and URL of an individual swapped service.
type ServiceStatus struct {
	TargetService       string       `json:"targetService"`
	WorkloadKind        WorkloadKind `json:"workloadKind,omitempty"`
	WorkloadName        string       `json:"workloadName"`
	Image               string       `json:"image"`
	Ready               bool         `json:"ready"`
	Message             string       `json:"message,omitempty"`
	PreviewURL          string       `json:"previewUrl,omitempty"`
	MeshRouteName       string       `json:"meshRouteName,omitempty"`
	ManifestPatched     bool         `json:"manifestPatched,omitempty"`
	CreatedFromManifest bool         `json:"createdFromManifest,omitempty"`
	DevMode             DevMode      `json:"devMode,omitempty"`
	DevPorts            []int32      `json:"devPorts,omitempty"`
	DevSecretName       string       `json:"devSecretName,omitempty"`
}

// RegisteredTeardownHook records a postTeardown hook (along with whether it originated from a
// ServiceProfile and its PVC env vars) in status so removing a service from spec.services or
// deleting its ServiceProfile can never skip teardown cleanup (L11).
type RegisteredTeardownHook struct {
	FromProfile bool              `json:"fromProfile,omitempty"`
	Hook        HookJobSpec       `json:"hook"`
	PVCEnvVars  map[string]string `json:"pvcEnvVars,omitempty"`
}

// PreviewEnvironmentStatus defines the observed state of PreviewEnvironment.
type PreviewEnvironmentStatus struct {
	ObservedGeneration      int64                    `json:"observedGeneration,omitempty"`
	Phase                   PreviewPhase             `json:"phase,omitempty"`
	PreviewURL              string                   `json:"previewUrl,omitempty"`
	RoutingHeader           string                   `json:"routingHeader,omitempty"`
	PostgresDatabase        string                   `json:"postgresDatabase,omitempty"`
	PostgresCopyMethod      string                   `json:"postgresCopyMethod,omitempty"`
	PostgresDatabases       []PostgresDatabaseStatus `json:"postgresDatabases,omitempty"`
	RedisDbIndex            *int32                   `json:"redisDbIndex,omitempty"`
	RedisService            string                   `json:"redisService,omitempty"`
	EphemeralServices       []EphemeralServiceStatus `json:"ephemeralServices,omitempty"`
	ExternalSecrets         *ExternalSecretsStatus   `json:"externalSecrets,omitempty"`
	LastDeployedAt          *metav1.Time             `json:"lastDeployedAt,omitempty"`
	LastActiveAt            *metav1.Time             `json:"lastActiveAt,omitempty"`
	Sleeping                bool                     `json:"sleeping,omitempty"`
	HookOutputKeys          []string                 `json:"hookOutputKeys,omitempty"`
	CompletedHooks          []string                 `json:"completedHooks,omitempty"`
	RegisteredTeardownHooks []RegisteredTeardownHook `json:"registeredTeardownHooks,omitempty"`
	ExpiresAt               string                   `json:"expiresAt,omitempty"`
	Services                []ServiceStatus          `json:"services,omitempty"`
	Conditions              []PreviewCondition       `json:"conditions,omitempty"`
}

// PreviewEnvironment is the Schema for the previewenvironments API.
type PreviewEnvironment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PreviewEnvironmentSpec   `json:"spec,omitempty"`
	Status PreviewEnvironmentStatus `json:"status,omitempty"`
}

// PreviewEnvironmentList contains a list of PreviewEnvironment.
type PreviewEnvironmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PreviewEnvironment `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PreviewEnvironment{}, &PreviewEnvironmentList{})
}

// Helper methods for effective defaults.

func (p *PreviewEnvironment) EffectiveRoutingMode() RoutingMode {
	if p.Spec.Routing == nil || p.Spec.Routing.Mode == "" {
		return RoutingModeBoth
	}
	return p.Spec.Routing.Mode
}

func (p *PreviewEnvironment) EffectiveHeaderName() string {
	if p.Spec.Routing == nil || p.Spec.Routing.HeaderName == "" {
		return "x-preview-id"
	}
	return p.Spec.Routing.HeaderName
}

func (p *PreviewEnvironment) EffectiveHeaderValue() string {
	if p.Spec.Routing != nil && p.Spec.Routing.HeaderValue != "" {
		return p.Spec.Routing.HeaderValue
	}
	if p.Annotations != nil {
		if tok := p.Annotations["klados.io/header-token"]; tok != "" {
			return tok
		}
	}
	return p.Name
}

// EffectiveRandomHeaderValue returns whether a random routing token should be generated when HeaderValue is empty.
// Defaults to true (S3) so preview headers are unguessable by default.
func (p *PreviewEnvironment) EffectiveRandomHeaderValue() bool {
	if p.Spec.Routing == nil || p.Spec.Routing.RandomHeaderValue == nil {
		return true
	}
	return *p.Spec.Routing.RandomHeaderValue
}

func (p *PreviewEnvironment) EffectiveBaggageKey() string {
	if p.Spec.Routing != nil && p.Spec.Routing.BaggageKey != "" {
		return p.Spec.Routing.BaggageKey
	}
	return "klados-preview"
}

func (p *PreviewEnvironment) EffectiveUseBaggage() bool {
	return p.Spec.Routing != nil && p.Spec.Routing.UseBaggage
}

func (p *PreviewEnvironment) EffectiveTTL() string {
	if p.Spec.TTL == "" {
		return "24h"
	}
	return p.Spec.TTL
}

// EffectiveServices returns the normalized list of services to swap.
// If Spec.Services is populated, it is returned directly; otherwise the legacy
// TargetService/Image fields are wrapped as a single-element slice.
func (p *PreviewEnvironment) EffectiveServices() []ServiceOverride {
	if len(p.Spec.Services) > 0 {
		out := make([]ServiceOverride, len(p.Spec.Services))
		for i := range p.Spec.Services {
			p.Spec.Services[i].DeepCopyInto(&out[i])
		}
		return out
	}
	if p.Spec.TargetService == "" {
		return nil
	}
	var routeRef string
	if p.Spec.Routing != nil {
		routeRef = p.Spec.Routing.HTTPRouteRef
	}
	return []ServiceOverride{
		{
			TargetService: p.Spec.TargetService,
			Image:         p.Spec.Image,
			ContainerName: p.Spec.ContainerName,
			HTTPRouteRef:  routeRef,
		},
	}
}

func truncateKubeLabelName(name string) string {
	if len(name) <= 63 {
		return name
	}
	h := sha256.Sum256([]byte(name))
	suffix := hex.EncodeToString(h[:4])
	return strings.TrimRight(name[:54], "-") + "-" + suffix
}

func (p *PreviewEnvironment) WorkloadNameFor(targetService string) string {
	return truncateKubeLabelName(targetService + "-" + p.Name)
}

func (p *PreviewEnvironment) PreviewWorkloadName() string {
	svcs := p.EffectiveServices()
	if len(svcs) > 0 {
		return p.WorkloadNameFor(svcs[0].TargetService)
	}
	return truncateKubeLabelName(p.Spec.TargetService + "-" + p.Name)
}

func (p *PreviewEnvironment) SecretName() string {
	return truncateKubeLabelName("prev-" + p.Name + "-secrets")
}

func (p *PreviewEnvironment) DevAuthSecretName() string {
	return truncateKubeLabelName("prev-" + p.Name + "-dev-auth")
}
