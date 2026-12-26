package v1alpha1

// DevMode selects how a service runs during local development ("tunnel" or "sync").
type DevMode string

const (
	// DevModeTunnel replaces the preview workload container with the unprivileged klados-tunnel
	// stub pod so cluster traffic tunnels to the developer's local process and local egress dials
	// through the cluster pod's network namespace.
	DevModeTunnel DevMode = "tunnel"

	// DevModeSync runs a dev container inside the cluster with a klados-tunnel sidecar that
	// receives incremental file syncs from the developer's laptop into a shared workspace volume.
	DevModeSync DevMode = "sync"
)

// DevForwardSpec declares an explicit in-cluster TCP endpoint to forward to localhost during klados dev.
type DevForwardSpec struct {
	// Name is an optional label for this forward entry.
	// +optional
	Name string `json:"name,omitempty"`

	// Host is the in-cluster DNS name or IP reachable from the preview pod (e.g. "billing.app.svc").
	Host string `json:"host"`

	// Port is the remote TCP port on Host.
	Port int32 `json:"port"`

	// LocalPort optionally pins the local loopback port (0 = auto-assign an ephemeral port).
	// +optional
	LocalPort int32 `json:"localPort,omitempty"`
}

// DevSyncSpec configures in-cluster hot-reload file synchronization (when dev.mode is "sync").
type DevSyncSpec struct {
	// Image is the dev container image with language toolchains installed.
	// When omitted, the baseline container image is used. Must satisfy AllowedImageRegistries.
	// +optional
	Image string `json:"image,omitempty"`

	// WorkDir is the container directory mounted as a shared writable volume between the app container
	// and the klados-tunnel sync sidecar. Defaults to "/workspace".
	// +optional
	WorkDir string `json:"workDir,omitempty"`

	// Command overrides the target container's entrypoint when running in sync dev mode.
	// +optional
	Command []string `json:"command,omitempty"`

	// Args overrides the target container's arguments when running in sync dev mode.
	// +optional
	Args []string `json:"args,omitempty"`

	// CachePVCSize optionally backs WorkDir with a per-preview PersistentVolumeClaim (e.g. "5Gi")
	// instead of an emptyDir so dependency/build caches survive pod restarts.
	// +optional
	CachePVCSize string `json:"cachePvcSize,omitempty"`

	// StorageClassName optionally sets the StorageClassName when CachePVCSize is specified.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// DebugPorts lists container ports (e.g. 9229 for Node inspect, 2345 for Delve) automatically
	// forwarded to localhost by klados dev when attached in sync mode.
	// +optional
	DebugPorts []int32 `json:"debugPorts,omitempty"`
}

// EffectiveWorkDir returns the workspace mount path for sync mode (defaults to "/workspace").
func (s *DevSyncSpec) EffectiveWorkDir() string {
	if s == nil || s.WorkDir == "" {
		return "/workspace"
	}
	return s.WorkDir
}

// ServiceDevSpec configures local hot-reload development for a single preview workload.
type ServiceDevSpec struct {
	// Enabled switches this workload into local development mode ("tunnel" or "sync").
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// Mode selects "tunnel" (default: local process via klados-tunnel stub pod) or
	// "sync" (in-cluster dev container + klados-tunnel file-sync sidecar).
	// +optional
	Mode DevMode `json:"mode,omitempty"`

	// Ports overrides the container ports bound by klados-tunnel for reverse ingress forwarding.
	// When omitted, Klados auto-detects ports from the baseline Service targetPorts and containerPorts.
	// +optional
	Ports []int32 `json:"ports,omitempty"`

	// SkipInitContainers omits baseline initContainers when running in dev mode (default false so
	// database schema migration initContainers still execute against the preview database).
	// +optional
	SkipInitContainers bool `json:"skipInitContainers,omitempty"`

	// Forwards declares additional in-cluster host:port endpoints to forward to localhost beyond
	// URLs automatically discovered from the pod's environment variables.
	// +optional
	Forwards []DevForwardSpec `json:"forwards,omitempty"`

	// Sync configures in-cluster file synchronization when Mode is "sync".
	// +optional
	Sync *DevSyncSpec `json:"sync,omitempty"`
}

// IsEnabled returns true when local dev mode is enabled for this workload.
func (d *ServiceDevSpec) IsEnabled() bool {
	return d != nil && d.Enabled
}

// EffectiveMode returns the dev mode ("tunnel" by default).
func (d *ServiceDevSpec) EffectiveMode() DevMode {
	if d == nil || d.Mode == "" {
		return DevModeTunnel
	}
	return d.Mode
}
