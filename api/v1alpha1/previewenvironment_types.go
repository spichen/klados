package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RoutingMode defines how preview traffic is routed to the ephemeral workload.
type RoutingMode string

const (
	RoutingModeHeader    RoutingMode = "header"
	RoutingModeSubdomain RoutingMode = "subdomain"
	RoutingModeBoth      RoutingMode = "both"
)

// PostgresMode defines how Postgres isolation is provisioned for a preview.
type PostgresMode string

const (
	PostgresModeReflink       PostgresMode = "pg18-reflink"
	PostgresModeSnapshotClone PostgresMode = "snapshot-clone"
	PostgresModeShared        PostgresMode = "shared"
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
	PhaseFailed       PreviewPhase = "Failed"
	PhaseTerminating  PreviewPhase = "Terminating"
)

// RoutingSpec configures Gateway API HTTPRoute patching for the preview.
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
	// Defaults to metadata.name.
	// +optional
	HeaderValue string `json:"headerValue,omitempty"`

	// BaseDomain is the base domain used for subdomain routing (e.g. staging.example.com).
	// +optional
	BaseDomain string `json:"baseDomain,omitempty"`

	// HTTPRouteRef is the name of the existing Gateway API HTTPRoute in baseNamespace to patch
	// for single-service previews (or as a fallback when a ServiceOverride omits httpRouteRef).
	// +optional
	HTTPRouteRef string `json:"httpRouteRef,omitempty"`
}

// PostgresSpec configures CloudNativePG database branching for the preview.
type PostgresSpec struct {
	// Enabled toggles Postgres provisioning. Defaults to true when ClusterRef is set.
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

	// AutoLatestSnapshot automatically selects the newest readyToUse VolumeSnapshot labeled
	// cnpg.io/cluster=<clusterRef> in snapshot-clone mode when SourceSnapshotRef is empty.
	// +optional
	AutoLatestSnapshot bool `json:"autoLatestSnapshot,omitempty"`

	// TemplateDatabase is the source database to clone in pg18-reflink mode.
	// Defaults to "staging".
	// +optional
	TemplateDatabase string `json:"templateDatabase,omitempty"`

	// EnvVarName is the environment variable injected into preview pods.
	// Defaults to "DATABASE_URL".
	// +optional
	EnvVarName string `json:"envVarName,omitempty"`
}

// IsEnabled returns whether Postgres provisioning is enabled.
func (p *PostgresSpec) IsEnabled() bool {
	if p == nil {
		return false
	}
	if p.Enabled == nil {
		return p.ClusterRef != ""
	}
	return *p.Enabled
}

// RedisSpec configures Redis isolation for the preview (ephemeral pod or logical DB lease).
type RedisSpec struct {
	// Enabled toggles Redis provisioning. Defaults to true when Mode is "ephemeral" or ServiceRef is set.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Mode selects the isolation strategy: "ephemeral" (dedicated redis pod per preview, recommended for
	// BullMQ, Streams, and Pub/Sub) or "logical-db" (shared Redis logical DB lease).
	// Defaults to "logical-db".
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

	// EnvVarName is the environment variable injected into preview pods.
	// Defaults to "REDIS_URL".
	// +optional
	EnvVarName string `json:"envVarName,omitempty"`
}

// EffectiveMode returns the Redis isolation mode, defaulting to logical-db for backwards compatibility.
func (r *RedisSpec) EffectiveMode() RedisMode {
	if r == nil || r.Mode == "" {
		return RedisModeLogicalDB
	}
	return r.Mode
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

// EnvVarOverride represents a key/value environment variable override for a preview workload.
type EnvVarOverride struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// ServiceOverride describes one baseline service to swap inside a multi-service PreviewEnvironment.
type ServiceOverride struct {
	// TargetService is the name of the baseline Deployment and Service to swap.
	TargetService string `json:"targetService"`

	// Image is the container image tag or digest built for the PR/MR.
	Image string `json:"image"`

	// ContainerName optionally selects the container to replace in multi-container pods.
	// +optional
	ContainerName string `json:"containerName,omitempty"`

	// HTTPRouteRef is the existing Gateway API HTTPRoute in baseNamespace to patch for this service.
	// +optional
	HTTPRouteRef string `json:"httpRouteRef,omitempty"`

	// MeshRouting enables east-west Gateway API Mesh (GAMMA) routing by creating an HTTPRoute
	// whose parentRef targets the baseline ClusterIP Service.
	// +optional
	MeshRouting bool `json:"meshRouting,omitempty"`

	// SubdomainPrefix optionally sets the subdomain label (<prefix>.<baseDomain>).
	// Defaults to <previewName> for single-service previews, or <targetService>-<previewName> for multi-service previews.
	// +optional
	SubdomainPrefix string `json:"subdomainPrefix,omitempty"`

	// EnvOverrides injects per-service environment variables (merged on top of top-level envOverrides).
	// +optional
	EnvOverrides []EnvVarOverride `json:"envOverrides,omitempty"`
}

// PreviewEnvironmentSpec defines the desired state of PreviewEnvironment.
type PreviewEnvironmentSpec struct {
	// BaseNamespace is the namespace containing the baseline staging workloads.
	BaseNamespace string `json:"baseNamespace"`

	// TargetService is the name of the baseline Deployment and Service to swap (single-service shorthand).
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
	// All services share the same routing header, branched Postgres DB, and Redis logical DB.
	// +optional
	Services []ServiceOverride `json:"services,omitempty"`

	// Routing configures how incoming HTTP traffic is routed to this preview.
	// +optional
	Routing *RoutingSpec `json:"routing,omitempty"`

	// Postgres configures CloudNativePG database isolation.
	// +optional
	Postgres *PostgresSpec `json:"postgres,omitempty"`

	// Redis configures standalone Redis logical DB isolation.
	// +optional
	Redis *RedisSpec `json:"redis,omitempty"`

	// TTL is a Go duration string (e.g. "24h", "2h30m") before automatic deletion.
	// Defaults to "24h".
	// +optional
	TTL string `json:"ttl,omitempty"`

	// EnvOverrides injects additional environment variables into all preview workloads.
	// +optional
	EnvOverrides []EnvVarOverride `json:"envOverrides,omitempty"`
}

// PreviewCondition describes the state of a sub-component of the PreviewEnvironment.
type PreviewCondition struct {
	Type               string      `json:"type"`
	Status             string      `json:"status"`
	Reason             string      `json:"reason,omitempty"`
	Message            string      `json:"message,omitempty"`
	LastTransitionTime metav1.Time `json:"lastTransitionTime,omitempty"`
}

// ServiceStatus tracks the live state and URL of an individual swapped service.
type ServiceStatus struct {
	TargetService string `json:"targetService"`
	WorkloadName  string `json:"workloadName"`
	Image         string `json:"image"`
	Ready         bool   `json:"ready"`
	PreviewURL    string `json:"previewUrl,omitempty"`
	MeshRouteName string `json:"meshRouteName,omitempty"`
}

// PreviewEnvironmentStatus defines the observed state of PreviewEnvironment.
type PreviewEnvironmentStatus struct {
	Phase            PreviewPhase       `json:"phase,omitempty"`
	PreviewURL       string             `json:"previewUrl,omitempty"`
	RoutingHeader    string             `json:"routingHeader,omitempty"`
	PostgresDatabase string             `json:"postgresDatabase,omitempty"`
	RedisDbIndex     *int32             `json:"redisDbIndex,omitempty"`
	RedisService     string             `json:"redisService,omitempty"`
	ExpiresAt        string             `json:"expiresAt,omitempty"`
	Services         []ServiceStatus    `json:"services,omitempty"`
	Conditions       []PreviewCondition `json:"conditions,omitempty"`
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
	if p.Spec.Routing == nil || p.Spec.Routing.HeaderValue == "" {
		return p.Name
	}
	return p.Spec.Routing.HeaderValue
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
		copy(out, p.Spec.Services)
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

func (p *PreviewEnvironment) WorkloadNameFor(targetService string) string {
	return targetService + "-" + p.Name
}

func (p *PreviewEnvironment) PreviewWorkloadName() string {
	svcs := p.EffectiveServices()
	if len(svcs) > 0 {
		return p.WorkloadNameFor(svcs[0].TargetService)
	}
	return p.Spec.TargetService + "-" + p.Name
}

func (p *PreviewEnvironment) SecretName() string {
	return "prev-" + p.Name + "-secrets"
}
