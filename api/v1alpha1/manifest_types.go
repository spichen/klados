package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

// ServiceManifestSpec overrides ports or settings on a preview Service (or defines a new Service
// when a PR chart introduces a brand-new workload or adds a Service to an existing workload).
type ServiceManifestSpec struct {
	// Ports replaces the baseline Service ports on the preview Service (or defines ports for a new Service).
	// +optional
	Ports []corev1.ServicePort `json:"ports,omitempty"`

	// Headless toggles ClusterIP: None on the preview Service when set.
	// +optional
	Headless *bool `json:"headless,omitempty"`

	// PublishNotReadyAddresses overrides PublishNotReadyAddresses on the preview Service when set.
	// +optional
	PublishNotReadyAddresses *bool `json:"publishNotReadyAddresses,omitempty"`

	// CreateIfMissing creates a preview Service even when no baseline Service exists in baseNamespace.
	// +optional
	CreateIfMissing bool `json:"createIfMissing,omitempty"`
}

// ServiceManifestOverride carries structured Helm/manifest diff overrides for a single service.
// For existing baseline workloads, PodSpecPatch is applied via Kubernetes Strategic Merge Patch before
// Klados injects preview isolation (DB/Redis/ESO/ConfigMaps) and locked ServiceProfile guardrails.
// For brand-new PR workloads (CreateIfMissing: true), PodTemplate provides the base PodTemplateSpec.
type ServiceManifestOverride struct {
	// CreateIfMissing permits provisioning this workload from PodTemplate when no baseline Deployment
	// or StatefulSet named targetService exists in baseNamespace.
	// +optional
	CreateIfMissing bool `json:"createIfMissing,omitempty"`

	// PodSpecPatch is a JSON Kubernetes Strategic Merge Patch applied to the baseline PodSpec
	// (supports container args/command, probes, ports, env, envFrom, volumeMounts, volumes, resources,
	// new sidecars/initContainers, and safe securityContext changes).
	// +optional
	PodSpecPatch *runtime.RawExtension `json:"podSpecPatch,omitempty"`

	// PodTemplate supplies the starting PodTemplateSpec when CreateIfMissing is true and no baseline
	// workload exists in baseNamespace.
	// +optional
	PodTemplate *corev1.PodTemplateSpec `json:"podTemplate,omitempty"`

	// PodAnnotations adds or updates annotations on the preview PodTemplate (subject to excludePodAnnotations).
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// RemovePodAnnotations removes the listed annotation keys from the preview PodTemplate.
	// +optional
	RemovePodAnnotations []string `json:"removePodAnnotations,omitempty"`

	// Service overrides preview Service ports/settings or defines a new preview Service.
	// +optional
	Service *ServiceManifestSpec `json:"service,omitempty"`

	// VolumeClaimTemplates defines StatefulSet PVCs when CreateIfMissing is true and workloadKind is StatefulSet.
	// +optional
	VolumeClaimTemplates []corev1.PersistentVolumeClaim `json:"volumeClaimTemplates,omitempty"`
}

// HTTPRouteOverride overrides or supplies Gateway API HTTPRoute rules from a PR Helm/manifest diff
// without ever mutating the baseline HTTPRoute in baseNamespace.
type HTTPRouteOverride struct {
	// Name is the baseline HTTPRoute name to override, or the logical route name when CreateIfMissing is true.
	Name string `json:"name"`

	// CreateIfMissing permits generating preview header/subdomain HTTPRoutes even when no baseline
	// HTTPRoute with this name exists in baseNamespace.
	// +optional
	CreateIfMissing bool `json:"createIfMissing,omitempty"`

	// ParentRefs specifies Gateway ParentRefs when CreateIfMissing is true.
	// +optional
	ParentRefs []gatewayv1.ParentReference `json:"parentRefs,omitempty"`

	// Hostnames specifies hostnames when CreateIfMissing is true (or overrides baseline hostnames).
	// +optional
	Hostnames []gatewayv1.Hostname `json:"hostnames,omitempty"`

	// Rules replaces the baseline HTTPRoute rules when building preview header and subdomain HTTPRoutes.
	// BackendRefs targeting swapped or PR-created services are automatically rewritten to preview Services.
	// +optional
	Rules []gatewayv1.HTTPRouteRule `json:"rules,omitempty"`
}
