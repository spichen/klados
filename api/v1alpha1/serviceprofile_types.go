package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ServiceProfileWorkload defines one Kubernetes Deployment or StatefulSet managed as part of a ServiceProfile.
// A single logical app (e.g. an Nx project like "monitoring" or "core") can expand into one or more workloads.
type ServiceProfileWorkload struct {
	// TargetService is the actual Kubernetes Deployment or StatefulSet name in the namespace (e.g. "core-api").
	TargetService string `json:"targetService"`

	// WorkloadKind selects "Deployment" or "StatefulSet". Auto-detected when omitted.
	// +optional
	WorkloadKind WorkloadKind `json:"workloadKind,omitempty"`

	// ServiceName optionally specifies the baseline Kubernetes Service name if different from TargetService.
	// +optional
	ServiceName string `json:"serviceName,omitempty"`

	// ContainerName optionally selects the primary container to swap.
	// +optional
	ContainerName string `json:"containerName,omitempty"`

	// Containers allows per-container overrides.
	// +optional
	Containers []ContainerOverride `json:"containers,omitempty"`

	// UpdateInitContainers controls whether init containers inherit the preview image and env (default true).
	// +optional
	UpdateInitContainers *bool `json:"updateInitContainers,omitempty"`

	// HTTPRouteRef is the baseline Gateway API HTTPRoute for this workload.
	// +optional
	HTTPRouteRef string `json:"httpRouteRef,omitempty"`

	// MeshRouting enables east-west GAMMA mesh routing for this workload.
	// +optional
	MeshRouting bool `json:"meshRouting,omitempty"`

	// SubdomainPrefix optionally sets a per-workload subdomain prefix.
	// +optional
	SubdomainPrefix string `json:"subdomainPrefix,omitempty"`

	// EnvOverrides defines mandatory or default environment variable overrides (e.g. disabling background sweeps).
	// +optional
	EnvOverrides []EnvVarOverride `json:"envOverrides,omitempty"`

	// VolumeOverrides defines mandatory or default volume isolations (e.g. isolating session-storage).
	// +optional
	VolumeOverrides []VolumeOverride `json:"volumeOverrides,omitempty"`

	// ConfigMapOverrides defines mandatory or default ConfigMap overrides (e.g. external system setup file).
	// +optional
	ConfigMapOverrides []ConfigMapOverride `json:"configMapOverrides,omitempty"`

	// SecretOverrides defines mandatory or default Secret overrides (e.g. overriding keys in an ESO-synced Secret).
	// +optional
	SecretOverrides []SecretOverride `json:"secretOverrides,omitempty"`

	// Resources defines default CPU/memory resource overrides for preview replicas.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// Dev defines default local development settings (mode, ports, forwards, sync image/command)
	// applied when a PreviewEnvironment enables dev mode on this workload.
	// +optional
	Dev *ServiceDevSpec `json:"dev,omitempty"`
}

// ServiceProfileSpec defines the platform-owned blueprint for safely previewing a logical service.
type ServiceProfileSpec struct {
	// Cloneable controls whether this service is permitted to be cloned in previews.
	// Set to false for unsafe services (e.g. IAM or services with destructive global sweeps). Defaults to true.
	// +optional
	Cloneable *bool `json:"cloneable,omitempty"`

	// LockOverrides prevents PreviewEnvironment callers from overriding or bypassing this profile's
	// volumeOverrides, configMapOverrides, envOverrides, and hooks. Defaults to true.
	// +optional
	LockOverrides *bool `json:"lockOverrides,omitempty"`

	// AllowedImageRegistries restricts image prefixes allowed for this service (in addition to KladosPolicy).
	// +optional
	AllowedImageRegistries []string `json:"allowedImageRegistries,omitempty"`

	// Workloads lists one or more Kubernetes Deployments/StatefulSets that this logical service expands to.
	// When empty, defaults to a single workload matching metadata.name.
	// +optional
	Workloads []ServiceProfileWorkload `json:"workloads,omitempty"`

	// Postgres defines default Postgres database entries automatically attached when this service is previewed.
	// +optional
	Postgres *PostgresSpec `json:"postgres,omitempty"`

	// Redis defines default Redis settings (such as extra envVarNames like JOBS_REDIS_URL)
	// automatically merged when this service is previewed.
	// +optional
	Redis *RedisSpec `json:"redis,omitempty"`

	// EphemeralServices defines reusable per-preview ephemeral dependencies (e.g. OpenBao, Vault, MinIO)
	// automatically provisioned whenever this service is previewed.
	// +optional
	EphemeralServices []EphemeralServiceSpec `json:"ephemeralServices,omitempty"`

	// ExternalSecrets defines ESO SecretStore & ExternalSecret branching attached whenever this service is previewed.
	// +optional
	ExternalSecrets *ExternalSecretsSpec `json:"externalSecrets,omitempty"`

	// Hooks defines mandatory preProvision and postTeardown Jobs (e.g. external resource teardown)
	// automatically attached whenever this service is included in a PreviewEnvironment.
	// +optional
	Hooks *HooksSpec `json:"hooks,omitempty"`
}

// IsCloneable returns whether this ServiceProfile permits cloning (defaults to true).
func (s *ServiceProfileSpec) IsCloneable() bool {
	if s == nil || s.Cloneable == nil {
		return true
	}
	return *s.Cloneable
}

// IsLockOverrides returns whether profile isolation rules take precedence over caller overrides (defaults to true).
func (s *ServiceProfileSpec) IsLockOverrides() bool {
	if s == nil || s.LockOverrides == nil {
		return true
	}
	return *s.LockOverrides
}

// ServiceProfile is a platform-owned blueprint defining how a logical service is safely isolated in previews.
type ServiceProfile struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec ServiceProfileSpec `json:"spec,omitempty"`
}

// ServiceProfileList contains a list of ServiceProfile.
type ServiceProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ServiceProfile `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ServiceProfile{}, &ServiceProfileList{})
}
