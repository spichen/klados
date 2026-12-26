package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// DevConfig is the repo-checked-in klados.yaml configuration for mixed-workload monorepos.
type DevConfig struct {
	Namespace      string                       `yaml:"namespace,omitempty"`
	BaseNamespace  string                       `yaml:"baseNamespace,omitempty"`
	TTL            string                       `yaml:"ttl,omitempty"`
	IdleSleepAfter string                       `yaml:"idleSleepAfter,omitempty"`
	Routing        *DevRoutingConfig            `yaml:"routing,omitempty"`
	Postgres       *DevPostgresConfig           `yaml:"postgres,omitempty"`
	Redis          *DevRedisConfig              `yaml:"redis,omitempty"`
	Services       map[string]*DevServiceConfig `yaml:"services,omitempty"`

	// rootDir is the directory containing klados.yaml (used to resolve relative service dirs).
	rootDir string
}

type DevRoutingConfig struct {
	Mode               string `yaml:"mode,omitempty"`
	ProxyDomain        string `yaml:"proxyDomain,omitempty"`
	BaseDomain         string `yaml:"baseDomain,omitempty"`
	HTTPRouteRef       string `yaml:"httpRouteRef,omitempty"`
	Baggage            bool   `yaml:"baggage,omitempty"`
	BaggageKey         string `yaml:"baggageKey,omitempty"`
	RandomHeader       *bool  `yaml:"randomHeader,omitempty"`
	RewriteServiceURLs bool   `yaml:"rewriteServiceUrls,omitempty"`
	UnifiedSubdomain   *bool  `yaml:"unifiedSubdomain,omitempty"`
}

type DevPostgresConfig struct {
	Enabled    *bool  `yaml:"enabled,omitempty"`
	Cluster    string `yaml:"cluster,omitempty"`
	Mode       string `yaml:"mode,omitempty"`
	CopyMode   string `yaml:"copyMode,omitempty"`
	TemplateDB string `yaml:"templateDb,omitempty"`
	EnvVar     string `yaml:"envVar,omitempty"`
}

type DevRedisConfig struct {
	Enabled      *bool    `yaml:"enabled,omitempty"`
	Mode         string   `yaml:"mode,omitempty"`
	Service      string   `yaml:"service,omitempty"`
	Port         int32    `yaml:"port,omitempty"`
	EnvVar       string   `yaml:"envVar,omitempty"`
	ExtraEnvVars []string `yaml:"extraEnvVars,omitempty"`
}

type DevPortMapping struct {
	Remote int32 `yaml:"remote"`
	Local  int32 `yaml:"local"`
}

type DevSyncConfig struct {
	Image            string   `yaml:"image,omitempty"`
	WorkDir          string   `yaml:"workDir,omitempty"`
	Command          []string `yaml:"command,omitempty"`
	Args             []string `yaml:"args,omitempty"`
	CachePVCSize     string   `yaml:"cachePvcSize,omitempty"`
	StorageClassName string   `yaml:"storageClassName,omitempty"`
	Ignore           []string `yaml:"ignore,omitempty"`
	DebugPorts       []int32  `yaml:"debugPorts,omitempty"`
}

type DevServiceConfig struct {
	TargetService      string                           `yaml:"targetService,omitempty"`
	Profile            string                           `yaml:"profile,omitempty"`
	WorkloadKind       string                           `yaml:"workloadKind,omitempty"`
	ServiceName        string                           `yaml:"serviceName,omitempty"`
	ContainerName      string                           `yaml:"containerName,omitempty"`
	HTTPRouteRef       string                           `yaml:"httpRouteRef,omitempty"`
	MeshRouting        bool                             `yaml:"meshRouting,omitempty"`
	SubdomainPrefix    string                           `yaml:"subdomainPrefix,omitempty"`
	Mode               string                           `yaml:"mode,omitempty"` // "tunnel" (default) or "sync"
	Dir                string                           `yaml:"dir,omitempty"`
	Command            []string                         `yaml:"command,omitempty"`
	Ports              []DevPortMapping                 `yaml:"ports,omitempty"`
	Forwards           []previewv1alpha1.DevForwardSpec `yaml:"forwards,omitempty"`
	ExtraEnv           map[string]string                `yaml:"extraEnv,omitempty"`
	SkipInitContainers bool                             `yaml:"skipInitContainers,omitempty"`
	EnvFile            string                           `yaml:"envFile,omitempty"`
	Sync               *DevSyncConfig                   `yaml:"sync,omitempty"`
}

// FindDevConfigFile walks up from startDir looking for klados.yaml or klados.yml.
func FindDevConfigFile(startDir string) string {
	dir, err := filepath.Abs(startDir)
	if err != nil {
		return ""
	}
	for {
		for _, name := range []string{"klados.yaml", "klados.yml"} {
			candidate := filepath.Join(dir, name)
			if info, statErr := os.Stat(candidate); statErr == nil && !info.IsDir() {
				return candidate
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return ""
		}
		dir = parent
	}
}

// LoadDevConfig reads and validates a klados.yaml file.
func LoadDevConfig(path string) (*DevConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var cfg DevConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	cfg.rootDir = filepath.Dir(absPath)

	for name, svc := range cfg.Services {
		if svc == nil {
			cfg.Services[name] = &DevServiceConfig{TargetService: name}
			svc = cfg.Services[name]
		}
		if svc.TargetService == "" {
			svc.TargetService = name
		}
		if svc.Mode == "" {
			svc.Mode = string(previewv1alpha1.DevModeTunnel)
		}
		if svc.Mode != string(previewv1alpha1.DevModeTunnel) && svc.Mode != string(previewv1alpha1.DevModeSync) {
			return nil, fmt.Errorf("%s: service %q has invalid mode %q (expected tunnel or sync)", path, name, svc.Mode)
		}
	}
	return &cfg, nil
}

// RootDir returns the directory containing klados.yaml.
func (c *DevConfig) RootDir() string {
	if c == nil {
		return ""
	}
	return c.rootDir
}

// ServiceNames returns sorted logical service names declared in klados.yaml.
func (c *DevConfig) ServiceNames() []string {
	if c == nil {
		return nil
	}
	names := make([]string, 0, len(c.Services))
	for k := range c.Services {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// ResolveDir resolves a service's working directory relative to klados.yaml's root.
func (c *DevConfig) ResolveDir(svc *DevServiceConfig) string {
	base := ""
	if c != nil {
		base = c.rootDir
	}
	if svc == nil || svc.Dir == "" {
		if base != "" {
			return base
		}
		wd, _ := os.Getwd()
		return wd
	}
	if filepath.IsAbs(svc.Dir) {
		return svc.Dir
	}
	if base != "" {
		return filepath.Join(base, svc.Dir)
	}
	abs, err := filepath.Abs(svc.Dir)
	if err != nil {
		return svc.Dir
	}
	return abs
}

// ToServiceOverride converts a DevServiceConfig into a PreviewEnvironment ServiceOverride with dev mode enabled.
func (svc *DevServiceConfig) ToServiceOverride() previewv1alpha1.ServiceOverride {
	devSpec := &previewv1alpha1.ServiceDevSpec{
		Enabled:            true,
		Mode:               previewv1alpha1.DevMode(svc.Mode),
		SkipInitContainers: svc.SkipInitContainers,
		Forwards:           append([]previewv1alpha1.DevForwardSpec(nil), svc.Forwards...),
	}
	if devSpec.Mode == "" {
		devSpec.Mode = previewv1alpha1.DevModeTunnel
	}
	for _, pm := range svc.Ports {
		if pm.Remote > 0 {
			devSpec.Ports = append(devSpec.Ports, pm.Remote)
		}
	}
	if devSpec.Mode == previewv1alpha1.DevModeSync && svc.Sync != nil {
		sc := &previewv1alpha1.DevSyncSpec{
			Image:        svc.Sync.Image,
			WorkDir:      svc.Sync.WorkDir,
			Command:      append([]string(nil), svc.Sync.Command...),
			Args:         append([]string(nil), svc.Sync.Args...),
			CachePVCSize: svc.Sync.CachePVCSize,
			DebugPorts:   append([]int32(nil), svc.Sync.DebugPorts...),
		}
		if svc.Sync.StorageClassName != "" {
			s := svc.Sync.StorageClassName
			sc.StorageClassName = &s
		}
		devSpec.Sync = sc
	}

	ov := previewv1alpha1.ServiceOverride{
		TargetService:   svc.TargetService,
		ProfileRef:      svc.Profile,
		ServiceName:     svc.ServiceName,
		ContainerName:   svc.ContainerName,
		HTTPRouteRef:    svc.HTTPRouteRef,
		MeshRouting:     svc.MeshRouting,
		SubdomainPrefix: svc.SubdomainPrefix,
		Dev:             devSpec,
	}
	switch strings.ToLower(svc.WorkloadKind) {
	case "deployment":
		ov.WorkloadKind = previewv1alpha1.WorkloadKindDeployment
	case "statefulset":
		ov.WorkloadKind = previewv1alpha1.WorkloadKindStatefulSet
	}
	return ov
}

// parsePortMapping parses "remote:local" or "port" (where remote == local).
func parsePortMapping(raw string) (DevPortMapping, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return DevPortMapping{}, fmt.Errorf("empty port mapping")
	}
	if !strings.Contains(raw, ":") {
		p, err := strconv.Atoi(raw)
		if err != nil || p <= 0 || p > 65535 {
			return DevPortMapping{}, fmt.Errorf("invalid port %q", raw)
		}
		return DevPortMapping{Remote: int32(p), Local: int32(p)}, nil
	}
	parts := strings.SplitN(raw, ":", 2)
	r, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
	l, err2 := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err1 != nil || err2 != nil || r <= 0 || r > 65535 || l <= 0 || l > 65535 {
		return DevPortMapping{}, fmt.Errorf("invalid port mapping %q (expected remote:local)", raw)
	}
	return DevPortMapping{Remote: int32(r), Local: int32(l)}, nil
}

// parseForwardFlag parses "[localPort:]host:remotePort" (e.g. "billing.app.svc:8080" or "18080:billing.app.svc:8080").
func parseForwardFlag(raw string) (previewv1alpha1.DevForwardSpec, error) {
	raw = strings.TrimSpace(raw)
	parts := strings.Split(raw, ":")
	switch len(parts) {
	case 2:
		p, err := strconv.Atoi(parts[1])
		if err != nil || p <= 0 || p > 65535 || strings.TrimSpace(parts[0]) == "" {
			return previewv1alpha1.DevForwardSpec{}, fmt.Errorf("invalid --forward %q (expected host:port or localPort:host:port)", raw)
		}
		return previewv1alpha1.DevForwardSpec{Host: strings.TrimSpace(parts[0]), Port: int32(p)}, nil
	case 3:
		lp, err1 := strconv.Atoi(parts[0])
		rp, err2 := strconv.Atoi(parts[2])
		if err1 != nil || err2 != nil || lp <= 0 || lp > 65535 || rp <= 0 || rp > 65535 || strings.TrimSpace(parts[1]) == "" {
			return previewv1alpha1.DevForwardSpec{}, fmt.Errorf("invalid --forward %q (expected localPort:host:port)", raw)
		}
		return previewv1alpha1.DevForwardSpec{Host: strings.TrimSpace(parts[1]), Port: int32(rp), LocalPort: int32(lp)}, nil
	default:
		return previewv1alpha1.DevForwardSpec{}, fmt.Errorf("invalid --forward %q (expected host:port or localPort:host:port)", raw)
	}
}
