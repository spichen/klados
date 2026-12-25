package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
)

// EphemeralServicePort exposes an additional container and Service port on an ephemeral service.
type EphemeralServicePort struct {
	// Name is the Kubernetes port name (e.g. "console", "cluster").
	Name string `json:"name"`
	// Port is the Service and container port number.
	Port int32 `json:"port"`
	// Protocol defaults to TCP.
	// +optional
	Protocol corev1.Protocol `json:"protocol,omitempty"`
}

// EphemeralServiceSpec defines a reusable per-preview ephemeral stateful dependency
// (e.g. OpenBao with Declarative Self-Init, HashiCorp Vault, MinIO, Kafka/Redpanda, MongoDB, OpenSearch).
type EphemeralServiceSpec struct {
	// Name uniquely identifies this ephemeral service within the preview (e.g. "openbao", "vault", "minio").
	Name string `json:"name"`

	// Image is the container image to run (enforced against AllowedImageRegistries policy).
	Image string `json:"image"`

	// Command optionally overrides the container entrypoint.
	// +optional
	Command []string `json:"command,omitempty"`

	// Args optionally overrides container arguments.
	// Supports placeholders: {{.PreviewName}}, {{.BaseNamespace}}, {{.ServiceHost}}, {{.ServiceURL}},
	// {{.GeneratedSecret.<KEY>}}, {{.PostgresURL}}, {{.PostgresHost}}, {{.PostgresPort}},
	// {{.PostgresDatabase}}, {{.PostgresUser}}, {{.PostgresPassword}}, {{.RedisURL}}.
	// +optional
	Args []string `json:"args,omitempty"`

	// Port is the primary container and ClusterIP Service port (e.g. 8200 for OpenBao/Vault).
	Port int32 `json:"port"`

	// ExtraPorts exposes optional additional ports on the container and Service.
	// +optional
	ExtraPorts []EphemeralServicePort `json:"extraPorts,omitempty"`

	// Env configures container environment variables. Plain values support the same placeholders as Args.
	// Values referencing generated secrets or DB/Redis passwords are automatically projected via SecretKeyRef.
	// +optional
	Env []EnvVarOverride `json:"env,omitempty"`

	// GeneratedSecrets lists keys to auto-generate as cryptographically random hex tokens persisted in a
	// per-preview Secret (`eph-prev-<preview>-<name>-auth`) across reconciles.
	// +optional
	GeneratedSecrets []string `json:"generatedSecrets,omitempty"`

	// ConfigFiles creates a per-preview ConfigMap (or Secret when values reference secret placeholders)
	// mounted at ConfigMountPath. Ideal for OpenBao Declarative Self-Initialization (`initialize` HCL),
	// Vault configs, or custom service configs.
	// +optional
	ConfigFiles map[string]string `json:"configFiles,omitempty"`

	// ConfigMountPath is the directory where ConfigFiles are mounted inside the container (e.g. "/openbao/config").
	// Defaults to "/klados/config" when ConfigFiles is non-empty.
	// +optional
	ConfigMountPath string `json:"configMountPath,omitempty"`

	// ReadinessPath is an optional HTTP GET path on Port for readiness probing (e.g. "/v1/sys/health").
	// When empty, Klados uses a TCP socket readiness probe on Port.
	// +optional
	ReadinessPath string `json:"readinessPath,omitempty"`

	// InjectEnv injects templated connection values into preview workloads (via prev-<name>-secrets Secret)
	// and preProvision/postTeardown hooks.
	// Example: {"VAULT_ADDR": "{{.ServiceURL}}", "VAULT_TOKEN": "{{.GeneratedSecret.root_token}}"}.
	// +optional
	InjectEnv map[string]string `json:"injectEnv,omitempty"`

	// Services restricts InjectEnv to the listed targetService names (empty = all preview workloads).
	// +optional
	Services []string `json:"services,omitempty"`

	// Resources overrides CPU/memory requests and limits for the ephemeral container.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// NetworkPolicy creates a NetworkPolicy isolating ingress to preview pods and AllowedNamespaces.
	// Defaults to true.
	// +optional
	NetworkPolicy *bool `json:"networkPolicy,omitempty"`

	// AllowedNamespaces lists additional namespaces permitted to connect to this ephemeral service
	// when NetworkPolicy is enabled (e.g. ["external-secrets"] for ESO controller pods).
	// +optional
	AllowedNamespaces []string `json:"allowedNamespaces,omitempty"`

	// RunAsUser optionally sets a non-root UID/GID for the ephemeral container.
	// +optional
	RunAsUser *int64 `json:"runAsUser,omitempty"`
}

// EffectiveNetworkPolicy returns whether NetworkPolicy isolation is enabled (defaults to true).
func (e *EphemeralServiceSpec) EffectiveNetworkPolicy() bool {
	if e == nil || e.NetworkPolicy == nil {
		return true
	}
	return *e.NetworkPolicy
}

// EphemeralServiceStatus reports the observed state of one ephemeral service.
type EphemeralServiceStatus struct {
	Name           string `json:"name"`
	ServiceName    string `json:"serviceName,omitempty"`
	Address        string `json:"address,omitempty"`
	AuthSecretName string `json:"authSecretName,omitempty"`
	Ready          bool   `json:"ready"`
	Message        string `json:"message,omitempty"`
}

// SecretOverride clones a baseline Kubernetes Secret with overridden data keys into a per-preview Secret
// and rewires all volume, envFrom, and secretKeyRef references in the preview pod.
type SecretOverride struct {
	// Name is the name of the baseline Secret in baseNamespace.
	Name string `json:"name"`

	// Data contains keys to add or override in the per-preview cloned Secret.
	// Values support placeholders: {{.PreviewName}}, {{.BaseNamespace}}, {{.WorkloadName}},
	// {{.TargetService}}, {{.HookOutput.<KEY>}}, {{.PostgresURL}}, {{.RedisURL}},
	// {{.EphemeralService.<NAME>.Host}}, {{.EphemeralService.<NAME>.URL}},
	// and {{.EphemeralService.<NAME>.Secret.<KEY>}}.
	Data map[string]string `json:"data"`
}

// ESOVaultStoreOverride overrides Vault/OpenBao provider settings on a per-preview ESO SecretStore.
// All fields support placeholders ({{.PreviewName}}, {{.BaseNamespace}}, {{.PreviewSecretName}},
// {{.HookOutput.<KEY>}}, {{.EphemeralService.<NAME>.URL}}, {{.EphemeralService.<NAME>.AuthSecretName}}).
type ESOVaultStoreOverride struct {
	// Server overrides spec.provider.vault.server (e.g. "{{.EphemeralService.openbao.URL}}").
	// +optional
	Server string `json:"server,omitempty"`

	// Path overrides spec.provider.vault.path (KV mount path, e.g. "secret").
	// +optional
	Path string `json:"path,omitempty"`

	// Version overrides spec.provider.vault.version ("v1" or "v2").
	// +optional
	Version string `json:"version,omitempty"`

	// Namespace overrides spec.provider.vault.namespace (e.g. "{{.HookOutput.VAULT_NAMESPACE}}").
	// +optional
	Namespace string `json:"namespace,omitempty"`

	// TokenSecretName overrides spec.provider.vault.auth.tokenSecretRef.name
	// (e.g. "{{.EphemeralService.openbao.AuthSecretName}}" or "{{.PreviewSecretName}}").
	// +optional
	TokenSecretName string `json:"tokenSecretName,omitempty"`

	// TokenSecretKey overrides spec.provider.vault.auth.tokenSecretRef.key (e.g. "root_token" or "VAULT_TOKEN").
	// +optional
	TokenSecretKey string `json:"tokenSecretKey,omitempty"`
}

// ExternalSecretsStoreSpec configures the per-preview namespaced ESO SecretStore.
type ExternalSecretsStoreSpec struct {
	// SourceStoreRef optionally clones an existing SecretStore (or ClusterSecretStore) as the base
	// before applying provider overrides (preserving TLS caProvider, version, path, etc.).
	// +optional
	SourceStoreRef string `json:"sourceStoreRef,omitempty"`

	// SourceStoreKind selects "SecretStore" (default) or "ClusterSecretStore" when SourceStoreRef is set.
	// +optional
	SourceStoreKind string `json:"sourceStoreKind,omitempty"`

	// Vault configures or overrides spec.provider.vault on the per-preview SecretStore
	// (compatible with both HashiCorp Vault and OpenBao).
	// +optional
	Vault *ESOVaultStoreOverride `json:"vault,omitempty"`
}

// ExternalSecretsSpec configures clean External Secrets Operator (ESO) SecretStore & ExternalSecret branching
// with automatic preview pod Secret rewiring and zero remoteRef key rewriting.
type ExternalSecretsSpec struct {
	// Enabled toggles ESO branching. Defaults to true when Refs is non-empty or AutoDiscover is true.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// APIVersion selects "auto" (tries external-secrets.io/v1 then v1beta1), "v1", or "v1beta1".
	// Defaults to "auto".
	// +optional
	APIVersion string `json:"apiVersion,omitempty"`

	// StoreName optionally overrides the per-preview namespaced SecretStore name (default "eso-store-prev-<preview>").
	// +optional
	StoreName string `json:"storeName,omitempty"`

	// Store configures the per-preview namespaced SecretStore backing cloned ExternalSecrets.
	// +optional
	Store *ExternalSecretsStoreSpec `json:"store,omitempty"`

	// Refs lists baseline ExternalSecret names in baseNamespace to clone against the preview SecretStore.
	// +optional
	Refs []string `json:"refs,omitempty"`

	// AutoDiscover finds baseline ExternalSecrets in baseNamespace whose target Kubernetes Secrets are
	// referenced by any swapped preview workload, clones them, and rewires the workload pods.
	// +optional
	AutoDiscover bool `json:"autoDiscover,omitempty"`

	// WaitTimeout bounds how long Klados waits for cloned ExternalSecrets to report Ready=True.
	// Defaults to "2m".
	// +optional
	WaitTimeout string `json:"waitTimeout,omitempty"`
}

// IsEnabled returns whether ExternalSecrets branching is enabled.
func (e *ExternalSecretsSpec) IsEnabled() bool {
	if e == nil {
		return false
	}
	if e.Enabled != nil {
		return *e.Enabled
	}
	return len(e.Refs) > 0 || e.AutoDiscover
}

// ExternalSecretsStatus reports the observed state of ESO branching on PreviewEnvironmentStatus.
type ExternalSecretsStatus struct {
	APIVersion    string            `json:"apiVersion,omitempty"`
	StoreName     string            `json:"storeName,omitempty"`
	ClonedSecrets map[string]string `json:"clonedSecrets,omitempty"` // baseline K8s Secret -> preview K8s Secret
	Ready         bool              `json:"ready"`
	Message       string            `json:"message,omitempty"`
}
