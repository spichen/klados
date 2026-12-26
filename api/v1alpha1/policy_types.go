package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// KladosPolicySpec defines declarative governance guardrails enforced on PreviewEnvironments.
// Multiple policies (cluster-wide + namespaced) are combined using most-restrictive semantics.
type KladosPolicySpec struct {
	// AllowedImageRegistries restricts all preview workload, container, and hook images to matching prefixes.
	// +optional
	AllowedImageRegistries []string `json:"allowedImageRegistries,omitempty"`

	// AllowedServices restricts which service names (or "ns/service") may be previewed.
	// +optional
	AllowedServices []string `json:"allowedServices,omitempty"`

	// DeniedServices blocks listed service names (or "ns/service") from being previewed.
	// +optional
	DeniedServices []string `json:"deniedServices,omitempty"`

	// RequireServiceProfile requires every service in a PreviewEnvironment to match an existing ServiceProfile.
	// +optional
	RequireServiceProfile bool `json:"requireServiceProfile,omitempty"`

	// AllowCrossNamespace permits spec.baseNamespace != metadata.namespace when true.
	// +optional
	AllowCrossNamespace *bool `json:"allowCrossNamespace,omitempty"`

	// MaxPreviewsPerNamespace caps concurrent active PreviewEnvironments in a namespace (0 = unlimited).
	// +optional
	MaxPreviewsPerNamespace int `json:"maxPreviewsPerNamespace,omitempty"`

	// MaxTTL caps the maximum allowed spec.ttl duration (e.g. "72h").
	// +optional
	MaxTTL string `json:"maxTtl,omitempty"`

	// AllowedPostgresModes restricts which spec.postgres.mode values are allowed.
	// +optional
	AllowedPostgresModes []PostgresMode `json:"allowedPostgresModes,omitempty"`

	// BlockCustomHooks prevents PreviewEnvironment callers from specifying custom hooks directly
	// (only hooks declared in platform-owned ServiceProfiles are permitted).
	// +optional
	BlockCustomHooks bool `json:"blockCustomHooks,omitempty"`

	// BlockCustomVolumeOverrides prevents PreviewEnvironment callers from specifying arbitrary volumeOverrides
	// directly (only overrides declared in ServiceProfiles are permitted).
	// +optional
	BlockCustomVolumeOverrides bool `json:"blockCustomVolumeOverrides,omitempty"`

	// BlockCustomEphemeralServices prevents PreviewEnvironment callers from specifying custom ephemeralServices
	// directly (only ephemeralServices declared in platform-owned ServiceProfiles are permitted).
	// +optional
	BlockCustomEphemeralServices bool `json:"blockCustomEphemeralServices,omitempty"`

	// BlockCustomExternalSecrets prevents PreviewEnvironment callers from specifying custom externalSecrets
	// directly (only externalSecrets declared in platform-owned ServiceProfiles are permitted).
	// +optional
	BlockCustomExternalSecrets bool `json:"blockCustomExternalSecrets,omitempty"`

	// BlockCallerSecretRefs prevents PreviewEnvironment callers from referencing arbitrary Kubernetes Secrets
	// via envOverrides[].valueFrom.secretKeyRef, volumeOverrides (mode=secret), hooks[].envFrom, or redis.authSecretRef
	// (only Secret references declared in platform-owned ServiceProfiles are permitted).
	// +optional
	BlockCallerSecretRefs bool `json:"blockCallerSecretRefs,omitempty"`

	// BlockManifestOverrides forbids caller-supplied Helm/manifest diff overrides
	// (services[].manifest and routing.httpRouteOverrides).
	// +optional
	BlockManifestOverrides bool `json:"blockManifestOverrides,omitempty"`

	// BlockNewWorkloads forbids creating brand-new workloads or HTTPRoutes that do not exist in baseNamespace
	// (createIfMissing: true on services[].manifest or routing.httpRouteOverrides), while still allowing
	// patches against existing baseline services.
	// +optional
	BlockNewWorkloads bool `json:"blockNewWorkloads,omitempty"`

	// AllowDevMode permits services[].dev.enabled=true ("tunnel" or "sync" local dev mode).
	// Nil inherits operator default (--allow-dev-mode); false denies dev mode under most-restrictive-wins.
	// +optional
	AllowDevMode *bool `json:"allowDevMode,omitempty"`

	// BlockDevSyncMode forbids dev.mode="sync" while still allowing dev.mode="tunnel".
	// +optional
	BlockDevSyncMode bool `json:"blockDevSyncMode,omitempty"`

	// BlockDevFileExport prevents klados-tunnel from serving mounted ConfigMap/file contents to developer laptops.
	// +optional
	BlockDevFileExport bool `json:"blockDevFileExport,omitempty"`

	// RedactDevEnvKeys lists glob patterns (e.g. "*_MASTER_KEY", "AWS_SECRET_*") of environment variable names
	// that klados-tunnel must strip before returning resolved env vars to developer laptops.
	// +optional
	RedactDevEnvKeys []string `json:"redactDevEnvKeys,omitempty"`
}

// KladosPolicy is a namespaced governance policy enforced on PreviewEnvironments in the same namespace.
type KladosPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec KladosPolicySpec `json:"spec,omitempty"`
}

// KladosPolicyList contains a list of KladosPolicy.
type KladosPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KladosPolicy `json:"items"`
}

// KladosClusterPolicy is a cluster-wide governance policy enforced across all namespaces.
type KladosClusterPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec KladosPolicySpec `json:"spec,omitempty"`
}

// KladosClusterPolicyList contains a list of KladosClusterPolicy.
type KladosClusterPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KladosClusterPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&KladosPolicy{}, &KladosPolicyList{}, &KladosClusterPolicy{}, &KladosClusterPolicyList{})
}
