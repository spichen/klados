package manifestdiff

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	sigsyaml "sigs.k8s.io/yaml"
)

// ResourceKey uniquely identifies a Kubernetes resource within a ManifestSet.
type ResourceKey struct {
	APIVersion string
	Kind       string
	Name       string
}

func (k ResourceKey) String() string {
	return fmt.Sprintf("%s/%s", k.Kind, k.Name)
}

// ManifestSet holds parsed Kubernetes manifests split into Klados-supported kinds and other kinds.
type ManifestSet struct {
	Deployments  map[string]*appsv1.Deployment
	StatefulSets map[string]*appsv1.StatefulSet
	Services     map[string]*corev1.Service
	ConfigMaps   map[string]*corev1.ConfigMap
	HTTPRoutes   map[string]*gatewayv1.HTTPRoute
	Other        map[ResourceKey]map[string]any
}

// NewManifestSet returns an initialized empty ManifestSet.
func NewManifestSet() *ManifestSet {
	return &ManifestSet{
		Deployments:  map[string]*appsv1.Deployment{},
		StatefulSets: map[string]*appsv1.StatefulSet{},
		Services:     map[string]*corev1.Service{},
		ConfigMaps:   map[string]*corev1.ConfigMap{},
		HTTPRoutes:   map[string]*gatewayv1.HTTPRoute{},
		Other:        map[ResourceKey]map[string]any{},
	}
}

// LoadFromPaths reads one or more YAML file paths, directories (recursively), or "-" (stdin)
// into a ManifestSet. When namespace is non-empty, manifests explicitly targeting a different
// namespace are skipped (manifests with an empty namespace are included).
func LoadFromPaths(paths []string, stdin io.Reader, namespace string) (*ManifestSet, error) {
	set := NewManifestSet()
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if p == "-" {
			if stdin == nil {
				return nil, fmt.Errorf("stdin reader is nil for manifest path '-'")
			}
			data, err := io.ReadAll(stdin)
			if err != nil {
				return nil, fmt.Errorf("read manifests from stdin: %w", err)
			}
			if err := set.AddYAML(data, namespace); err != nil {
				return nil, fmt.Errorf("parse manifests from stdin: %w", err)
			}
			continue
		}

		info, err := os.Stat(p)
		if err != nil {
			return nil, fmt.Errorf("stat manifest path %q: %w", p, err)
		}
		if !info.IsDir() {
			data, err := os.ReadFile(p)
			if err != nil {
				return nil, fmt.Errorf("read manifest file %q: %w", p, err)
			}
			if err := set.AddYAML(data, namespace); err != nil {
				return nil, fmt.Errorf("parse manifest file %q: %w", p, err)
			}
			continue
		}

		var files []string
		err = filepath.WalkDir(p, func(path string, d os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				return nil
			}
			ext := strings.ToLower(filepath.Ext(path))
			if ext == ".yaml" || ext == ".yml" || ext == ".json" {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk manifest directory %q: %w", p, err)
		}
		sort.Strings(files)
		for _, f := range files {
			data, err := os.ReadFile(f)
			if err != nil {
				return nil, fmt.Errorf("read manifest file %q: %w", f, err)
			}
			if err := set.AddYAML(data, namespace); err != nil {
				return nil, fmt.Errorf("parse manifest file %q: %w", f, err)
			}
		}
	}
	return set, nil
}

// ParseYAML parses a multi-document YAML (or JSON) byte slice into a ManifestSet.
func ParseYAML(data []byte, namespace string) (*ManifestSet, error) {
	set := NewManifestSet()
	if err := set.AddYAML(data, namespace); err != nil {
		return nil, err
	}
	return set, nil
}

// AddYAML decodes all YAML documents in data and adds them into the ManifestSet.
func (s *ManifestSet) AddYAML(data []byte, namespace string) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	for {
		var node yaml.Node
		err := dec.Decode(&node)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("decode YAML document: %w", err)
		}
		if node.Kind == 0 || (node.Kind == yaml.DocumentNode && len(node.Content) == 0) {
			continue
		}
		docBytes, err := yaml.Marshal(&node)
		if err != nil {
			return fmt.Errorf("marshal YAML node: %w", err)
		}
		if strings.TrimSpace(string(docBytes)) == "" || strings.TrimSpace(string(docBytes)) == "null" {
			continue
		}
		jsonBytes, err := sigsyaml.YAMLToJSON(docBytes)
		if err != nil {
			return fmt.Errorf("convert YAML document to JSON: %w", err)
		}
		if bytes.Equal(bytes.TrimSpace(jsonBytes), []byte("null")) {
			continue
		}
		if err := s.addJSONObject(jsonBytes, namespace); err != nil {
			return err
		}
	}
	return nil
}

func (s *ManifestSet) addJSONObject(jsonBytes []byte, namespace string) error {
	var raw map[string]any
	if err := json.Unmarshal(jsonBytes, &raw); err != nil {
		return fmt.Errorf("unmarshal manifest JSON: %w", err)
	}
	if len(raw) == 0 {
		return nil
	}

	kind, _ := raw["kind"].(string)
	apiVersion, _ := raw["apiVersion"].(string)
	if kind == "" {
		return nil
	}

	// Expand Kubernetes List resources (e.g. kind: List or ServiceList).
	if strings.HasSuffix(kind, "List") {
		if items, ok := raw["items"].([]any); ok {
			for _, item := range items {
				itemBytes, err := json.Marshal(item)
				if err != nil {
					return err
				}
				if err := s.addJSONObject(itemBytes, namespace); err != nil {
					return err
				}
			}
			return nil
		}
	}

	metaMap, _ := raw["metadata"].(map[string]any)
	name, _ := metaMap["name"].(string)
	if name == "" {
		return nil
	}
	resNS, _ := metaMap["namespace"].(string)
	if namespace != "" && resNS != "" && resNS != namespace {
		return nil
	}

	switch {
	case kind == "Deployment" && (apiVersion == "apps/v1" || apiVersion == ""):
		var obj appsv1.Deployment
		if err := json.Unmarshal(jsonBytes, &obj); err != nil {
			return fmt.Errorf("unmarshal Deployment %s: %w", name, err)
		}
		s.Deployments[name] = &obj

	case kind == "StatefulSet" && (apiVersion == "apps/v1" || apiVersion == ""):
		var obj appsv1.StatefulSet
		if err := json.Unmarshal(jsonBytes, &obj); err != nil {
			return fmt.Errorf("unmarshal StatefulSet %s: %w", name, err)
		}
		s.StatefulSets[name] = &obj

	case kind == "Service" && (apiVersion == "v1" || apiVersion == ""):
		var obj corev1.Service
		if err := json.Unmarshal(jsonBytes, &obj); err != nil {
			return fmt.Errorf("unmarshal Service %s: %w", name, err)
		}
		s.Services[name] = &obj

	case kind == "ConfigMap" && (apiVersion == "v1" || apiVersion == ""):
		var obj corev1.ConfigMap
		if err := json.Unmarshal(jsonBytes, &obj); err != nil {
			return fmt.Errorf("unmarshal ConfigMap %s: %w", name, err)
		}
		s.ConfigMaps[name] = &obj

	case kind == "HTTPRoute" && strings.HasPrefix(apiVersion, "gateway.networking.k8s.io/"):
		var obj gatewayv1.HTTPRoute
		if err := json.Unmarshal(jsonBytes, &obj); err != nil {
			return fmt.Errorf("unmarshal HTTPRoute %s: %w", name, err)
		}
		s.HTTPRoutes[name] = &obj

	default:
		key := ResourceKey{APIVersion: apiVersion, Kind: kind, Name: name}
		s.Other[key] = normalizeOtherObject(raw)
	}
	return nil
}

// normalizeOtherObject strips noisy Helm metadata and live status fields so unchanged
// non-workload resources (like untouched RBAC, PDBs, HPAs) do not produce false diffs.
func normalizeOtherObject(raw map[string]any) map[string]any {
	b, err := json.Marshal(raw)
	if err != nil {
		return raw
	}
	var cp map[string]any
	if err := json.Unmarshal(b, &cp); err != nil {
		return raw
	}
	delete(cp, "status")
	if meta, ok := cp["metadata"].(map[string]any); ok {
		delete(meta, "resourceVersion")
		delete(meta, "uid")
		delete(meta, "generation")
		delete(meta, "creationTimestamp")
		delete(meta, "managedFields")
		if labels, ok := meta["labels"].(map[string]any); ok {
			for _, k := range noisyHelmLabels {
				delete(labels, k)
			}
			if len(labels) == 0 {
				delete(meta, "labels")
			}
		}
		if anns, ok := meta["annotations"].(map[string]any); ok {
			for k := range anns {
				if isNoisyHelmAnnotation(k) {
					delete(anns, k)
				}
			}
			if len(anns) == 0 {
				delete(meta, "annotations")
			}
		}
	}
	return cp
}

var noisyHelmLabels = []string{
	"helm.sh/chart",
	"app.kubernetes.io/version",
}

func isNoisyHelmAnnotation(key string) bool {
	return strings.HasPrefix(key, "meta.helm.sh/") ||
		strings.HasPrefix(key, "helm.sh/") ||
		key == "kubectl.kubernetes.io/restartedAt" ||
		key == "deployment.kubernetes.io/revision"
}
