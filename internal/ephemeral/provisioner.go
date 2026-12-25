package ephemeral

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

const (
	ComponentLabel         = "ephemeral-service"
	ServiceNameLabel       = "klados.io/ephemeral-service"
	annotationTemplateHash = "klados.io/template-hash"
	defaultConfigMountPath = "/klados/config"
)

var invalidKubeChars = regexp.MustCompile(`[^a-z0-9-]+`)

// TemplateContext carries preview-scoped values available for placeholder substitution
// in ephemeralServices configFiles, env, args, and injectEnv.
type TemplateContext struct {
	PreviewName       string
	BaseNamespace     string
	PreviewSecretName string
	PostgresURL       string
	PostgresHost      string
	PostgresPort      string
	PostgresDatabase  string
	PostgresUser      string
	PostgresPassword  string
	RedisURL          string
}

// Result reports the reconciled state and connection metadata of one ephemeral service.
type Result struct {
	Name             string
	ServiceName      string
	Host             string
	URL              string
	AuthSecretName   string
	GeneratedSecrets map[string]string
	InjectEnv        map[string]string
	Services         []string
	Ready            bool
	Message          string
}

// Provisioner manages per-preview generic ephemeral services (Deployment, Service,
// generated auth Secret, templated ConfigMap/Secret, and NetworkPolicy).
type Provisioner struct {
	Scheme      *runtime.Scheme
	PodDefaults *poddefaults.Config
}

// NewProvisioner creates a new ephemeral service Provisioner.
func NewProvisioner(scheme *runtime.Scheme, defaults *poddefaults.Config) *Provisioner {
	return &Provisioner{
		Scheme:      scheme,
		PodDefaults: defaults,
	}
}

func safeName(parts ...string) string {
	raw := strings.ToLower(strings.Join(parts, "-"))
	name := strings.Trim(invalidKubeChars.ReplaceAllString(raw, "-"), "-")
	if name == "" {
		name = "eph"
	}
	if len(name) <= 63 {
		return name
	}
	h := sha256.Sum256([]byte(raw))
	suffix := hex.EncodeToString(h[:4])
	return strings.TrimRight(name[:54], "-") + "-" + suffix
}

// ResourceName returns the deterministic Deployment, Service, and NetworkPolicy name.
func ResourceName(previewName, svcName string) string {
	return safeName("eph-prev", previewName, svcName)
}

// AuthSecretName returns the deterministic per-preview Secret name holding generated tokens and secret env projections.
func AuthSecretName(previewName, svcName string) string {
	return safeName("eph-prev", previewName, svcName, "auth")
}

// ConfigResourceName returns the deterministic ConfigMap or Secret name holding mounted ConfigFiles.
func ConfigResourceName(previewName, svcName string) string {
	return safeName("eph-prev", previewName, svcName, "cfg")
}

func selectorLabels(previewName, svcName string) map[string]string {
	return map[string]string{
		"klados.io/environment": previewName,
		"klados.io/component":   ComponentLabel,
		ServiceNameLabel:        svcName,
	}
}

func managedLabels(previewName, svcName string) map[string]string {
	l := selectorLabels(previewName, svcName)
	l["app.kubernetes.io/managed-by"] = "klados"
	return l
}

func assertOwnedByPreview(kind string, obj metav1.Object, previewName string) error {
	if obj == nil {
		return nil
	}
	l := obj.GetLabels()
	if l == nil || l["app.kubernetes.io/managed-by"] != "klados" || l["klados.io/environment"] != previewName {
		return fmt.Errorf("refusing to modify existing %s %s/%s not owned by preview %q (name collision)",
			kind, obj.GetNamespace(), obj.GetName(), previewName)
	}
	return nil
}

func (p *Provisioner) setOwnerRef(preview *previewv1alpha1.PreviewEnvironment, obj metav1.Object) {
	if preview == nil || obj == nil || p.Scheme == nil {
		return
	}
	if preview.Namespace != obj.GetNamespace() {
		return
	}
	_ = controllerutil.SetControllerReference(preview, obj, p.Scheme)
}

func computePodTemplateHash(tpl corev1.PodTemplateSpec) string {
	b, _ := json.Marshal(tpl)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

func generateRandomHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func containsSecretPlaceholder(s string) bool {
	return strings.Contains(s, "{{.GeneratedSecret.") ||
		strings.Contains(s, "{{.PostgresPassword}}") ||
		strings.Contains(s, "{{.PostgresURL}}") ||
		strings.Contains(s, "{{.RedisURL}}")
}

func buildReplacer(tctx TemplateContext, host, url string, port int32, authSecretName string, genSecrets map[string]string) *strings.Replacer {
	pairs := []string{
		"{{.PreviewName}}", tctx.PreviewName,
		"{{.BaseNamespace}}", tctx.BaseNamespace,
		"{{.PreviewSecretName}}", tctx.PreviewSecretName,
		"{{.ServiceHost}}", host,
		"{{.ServiceURL}}", url,
		"{{.ServicePort}}", strconv.Itoa(int(port)),
		"{{.AuthSecretName}}", authSecretName,
		"{{.PostgresURL}}", tctx.PostgresURL,
		"{{.PostgresHost}}", tctx.PostgresHost,
		"{{.PostgresPort}}", tctx.PostgresPort,
		"{{.PostgresDatabase}}", tctx.PostgresDatabase,
		"{{.PostgresUser}}", tctx.PostgresUser,
		"{{.PostgresPassword}}", tctx.PostgresPassword,
		"{{.RedisURL}}", tctx.RedisURL,
	}
	keys := make([]string, 0, len(genSecrets))
	for k := range genSecrets {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		pairs = append(pairs, "{{.GeneratedSecret."+k+"}}", genSecrets[k])
	}
	return strings.NewReplacer(pairs...)
}

// ProvisionAll reconciles all desired ephemeralServices and prunes any stale ones.
func (p *Provisioner) ProvisionAll(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	specs []previewv1alpha1.EphemeralServiceSpec,
	tctx TemplateContext,
) ([]Result, error) {
	desired := make(map[string]struct{}, len(specs))
	for _, s := range specs {
		if strings.TrimSpace(s.Name) != "" {
			desired[s.Name] = struct{}{}
		}
	}
	if err := p.TeardownStale(ctx, c, preview, desired); err != nil {
		return nil, err
	}
	if len(specs) == 0 {
		return nil, nil
	}

	results := make([]Result, 0, len(specs))
	for _, spec := range specs {
		res, err := p.provisionOne(ctx, c, preview, spec, tctx)
		if err != nil {
			return nil, err
		}
		results = append(results, res)
	}
	return results, nil
}

func (p *Provisioner) provisionOne(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	spec previewv1alpha1.EphemeralServiceSpec,
	tctx TemplateContext,
) (Result, error) {
	if strings.TrimSpace(spec.Name) == "" {
		return Result{}, fmt.Errorf("ephemeralService requires a non-empty name")
	}
	if strings.TrimSpace(spec.Image) == "" {
		return Result{}, fmt.Errorf("ephemeralService %q requires a non-empty image", spec.Name)
	}
	if spec.Port <= 0 || spec.Port > 65535 {
		return Result{}, fmt.Errorf("ephemeralService %q requires a valid port (1..65535)", spec.Name)
	}

	ns := preview.Spec.BaseNamespace
	resName := ResourceName(preview.Name, spec.Name)
	authSecName := AuthSecretName(preview.Name, spec.Name)
	cfgName := ConfigResourceName(preview.Name, spec.Name)
	labels := managedLabels(preview.Name, spec.Name)
	selLabels := selectorLabels(preview.Name, spec.Name)

	host := resName
	if preview.Namespace != ns {
		host = fmt.Sprintf("%s.%s.svc", resName, ns)
	}
	svcURL := fmt.Sprintf("http://%s:%d", host, spec.Port)

	// 1. Reconcile generated secrets (preserving existing values across reconciles).
	genSecrets := map[string]string{}
	secretProjections := map[string]string{} // extra keys stored in authSecName for secret-referencing env vars
	needsAuthSecret := len(spec.GeneratedSecrets) > 0
	for _, ev := range spec.Env {
		if !ev.Remove && ev.ValueFrom == nil && containsSecretPlaceholder(ev.Value) {
			needsAuthSecret = true
		}
	}

	if needsAuthSecret {
		existingSec := &corev1.Secret{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: authSecName}, existingSec)
		if getErr == nil {
			if ownerErr := assertOwnedByPreview("Secret", existingSec, preview.Name); ownerErr != nil {
				return Result{}, ownerErr
			}
			for _, k := range spec.GeneratedSecrets {
				if val := string(existingSec.Data[k]); val != "" {
					genSecrets[k] = val
				}
			}
		} else if !apierrors.IsNotFound(getErr) {
			return Result{}, fmt.Errorf("get ephemeral auth secret %s: %w", authSecName, getErr)
		}

		for _, k := range spec.GeneratedSecrets {
			if _, ok := genSecrets[k]; !ok {
				tok, err := generateRandomHex(16)
				if err != nil {
					return Result{}, fmt.Errorf("generate secret %q for ephemeralService %q: %w", k, spec.Name, err)
				}
				genSecrets[k] = tok
			}
		}
	}

	effectiveAuthSecret := ""
	if needsAuthSecret {
		effectiveAuthSecret = authSecName
	}
	replacer := buildReplacer(tctx, host, svcURL, spec.Port, effectiveAuthSecret, genSecrets)

	// 2. Build container env vars — project any value containing secret placeholders via SecretKeyRef
	// so secret material never appears in plaintext inside the Deployment PodSpec.
	containerEnvs := make([]corev1.EnvVar, 0, len(spec.Env))
	for _, ev := range spec.Env {
		if ev.Remove || ev.Name == "" {
			continue
		}
		if ev.ValueFrom != nil {
			containerEnvs = append(containerEnvs, corev1.EnvVar{
				Name:      ev.Name,
				ValueFrom: ev.ValueFrom.DeepCopy(),
			})
			continue
		}
		if containsSecretPlaceholder(ev.Value) {
			// If value is directly {{.GeneratedSecret.<key>}}, reference that key directly.
			if strings.HasPrefix(ev.Value, "{{.GeneratedSecret.") && strings.HasSuffix(ev.Value, "}}") {
				keyName := strings.TrimSuffix(strings.TrimPrefix(ev.Value, "{{.GeneratedSecret."), "}}")
				if _, ok := genSecrets[keyName]; ok {
					containerEnvs = append(containerEnvs, corev1.EnvVar{
						Name: ev.Name,
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{Name: authSecName},
								Key:                  keyName,
							},
						},
					})
					continue
				}
			}
			projKey := "_env_" + ev.Name
			secretProjections[projKey] = replacer.Replace(ev.Value)
			containerEnvs = append(containerEnvs, corev1.EnvVar{
				Name: ev.Name,
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: authSecName},
						Key:                  projKey,
					},
				},
			})
			continue
		}
		containerEnvs = append(containerEnvs, corev1.EnvVar{
			Name:  ev.Name,
			Value: replacer.Replace(ev.Value),
		})
	}

	if needsAuthSecret {
		authData := make(map[string][]byte, len(genSecrets)+len(secretProjections))
		for k, v := range genSecrets {
			authData[k] = []byte(v)
		}
		for k, v := range secretProjections {
			authData[k] = []byte(v)
		}
		if err := p.reconcileSecret(ctx, c, preview, ns, authSecName, labels, authData); err != nil {
			return Result{}, fmt.Errorf("reconcile ephemeral auth secret %s: %w", authSecName, err)
		}
	}

	// 3. Reconcile optional ConfigFiles (stored in a Secret when values contain secret placeholders,
	// or a ConfigMap otherwise).
	var configVolume *corev1.Volume
	var configMount *corev1.VolumeMount
	var configHash string
	if len(spec.ConfigFiles) > 0 {
		useSecret := false
		rendered := make(map[string]string, len(spec.ConfigFiles))
		keys := make([]string, 0, len(spec.ConfigFiles))
		for k, v := range spec.ConfigFiles {
			if containsSecretPlaceholder(v) {
				useSecret = true
			}
			rendered[k] = replacer.Replace(v)
			keys = append(keys, k)
		}
		sort.Strings(keys)
		h := sha256.New()
		for _, k := range keys {
			h.Write([]byte(k))
			h.Write([]byte{0})
			h.Write([]byte(rendered[k]))
			h.Write([]byte{0})
		}
		configHash = hex.EncodeToString(h.Sum(nil)[:8])

		mountPath := spec.ConfigMountPath
		if mountPath == "" {
			mountPath = defaultConfigMountPath
		}
		configMount = &corev1.VolumeMount{
			Name:      "klados-config",
			MountPath: mountPath,
			ReadOnly:  true,
		}

		if useSecret {
			secData := make(map[string][]byte, len(rendered))
			for k, v := range rendered {
				secData[k] = []byte(v)
			}
			if err := p.reconcileSecret(ctx, c, preview, ns, cfgName, labels, secData); err != nil {
				return Result{}, fmt.Errorf("reconcile ephemeral config secret %s: %w", cfgName, err)
			}
			_ = p.deleteOwnedConfigMap(ctx, c, preview.Name, ns, cfgName)
			mode := int32(0o400)
			configVolume = &corev1.Volume{
				Name: "klados-config",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName:  cfgName,
						DefaultMode: &mode,
					},
				},
			}
		} else {
			if err := p.reconcileConfigMap(ctx, c, preview, ns, cfgName, labels, rendered); err != nil {
				return Result{}, fmt.Errorf("reconcile ephemeral configmap %s: %w", cfgName, err)
			}
			_ = p.deleteOwnedSecret(ctx, c, preview.Name, ns, cfgName)
			configVolume = &corev1.Volume{
				Name: "klados-config",
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: cfgName},
					},
				},
			}
		}
	}

	// 4. Reconcile ClusterIP Service.
	svcPorts := make([]corev1.ServicePort, 0, 1+len(spec.ExtraPorts))
	containerPorts := make([]corev1.ContainerPort, 0, 1+len(spec.ExtraPorts))
	svcPorts = append(svcPorts, corev1.ServicePort{
		Name:       "main",
		Port:       spec.Port,
		TargetPort: intstr.FromInt32(spec.Port),
		Protocol:   corev1.ProtocolTCP,
	})
	containerPorts = append(containerPorts, corev1.ContainerPort{
		Name:          "main",
		ContainerPort: spec.Port,
		Protocol:      corev1.ProtocolTCP,
	})
	for _, ep := range spec.ExtraPorts {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		svcPorts = append(svcPorts, corev1.ServicePort{
			Name:       ep.Name,
			Port:       ep.Port,
			TargetPort: intstr.FromInt32(ep.Port),
			Protocol:   proto,
		})
		containerPorts = append(containerPorts, corev1.ContainerPort{
			Name:          ep.Name,
			ContainerPort: ep.Port,
			Protocol:      proto,
		})
	}

	if err := p.reconcileService(ctx, c, preview, ns, resName, labels, selLabels, svcPorts); err != nil {
		return Result{}, fmt.Errorf("reconcile ephemeral service %s: %w", resName, err)
	}

	// 5. Reconcile NetworkPolicy (default enabled).
	if spec.EffectiveNetworkPolicy() {
		if err := p.reconcileNetworkPolicy(ctx, c, preview, ns, resName, labels, selLabels, svcPorts, spec.AllowedNamespaces); err != nil {
			return Result{}, fmt.Errorf("reconcile ephemeral networkpolicy %s: %w", resName, err)
		}
	} else {
		_ = p.deleteOwnedNetworkPolicy(ctx, c, preview.Name, ns, resName)
	}

	// 6. Reconcile Deployment.
	renderedArgs := make([]string, len(spec.Args))
	for i, a := range spec.Args {
		renderedArgs[i] = replacer.Replace(a)
	}

	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
	}
	if spec.Resources != nil {
		resources = *spec.Resources.DeepCopy()
	}

	var probe *corev1.Probe
	if strings.TrimSpace(spec.ReadinessPath) != "" {
		probe = &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: spec.ReadinessPath,
					Port: intstr.FromInt32(spec.Port),
				},
			},
			InitialDelaySeconds: 1,
			PeriodSeconds:       2,
		}
	} else {
		probe = &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{
					Port: intstr.FromInt32(spec.Port),
				},
			},
			InitialDelaySeconds: 1,
			PeriodSeconds:       2,
		}
	}

	ctr := corev1.Container{
		Name:           spec.Name,
		Image:          spec.Image,
		Command:        append([]string(nil), spec.Command...),
		Args:           renderedArgs,
		Ports:          containerPorts,
		Env:            containerEnvs,
		Resources:      resources,
		ReadinessProbe: probe,
	}
	if configMount != nil {
		ctr.VolumeMounts = []corev1.VolumeMount{*configMount}
	}

	podAnnotations := map[string]string{}
	if configHash != "" {
		podAnnotations["klados.io/config-hash"] = configHash
	}

	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{ctr},
	}
	if configVolume != nil {
		podSpec.Volumes = []corev1.Volume{*configVolume}
	}
	if spec.RunAsUser != nil && *spec.RunAsUser > 0 {
		uid := *spec.RunAsUser
		nonRoot := true
		podSpec.SecurityContext = &corev1.PodSecurityContext{
			RunAsNonRoot: &nonRoot,
			RunAsUser:    &uid,
			RunAsGroup:   &uid,
			FSGroup:      &uid,
		}
	}
	p.PodDefaults.Apply(&podSpec)
	poddefaults.ApplyHelperSecurityDefaults(&podSpec)

	tpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      labels,
			Annotations: podAnnotations,
		},
		Spec: podSpec,
	}

	ready, err := p.reconcileDeployment(ctx, c, preview, ns, resName, labels, selLabels, tpl)
	if err != nil {
		return Result{}, fmt.Errorf("reconcile ephemeral deployment %s: %w", resName, err)
	}

	// 7. Render InjectEnv for preview workloads and hooks.
	injectEnv := make(map[string]string, len(spec.InjectEnv))
	for k, v := range spec.InjectEnv {
		injectEnv[k] = replacer.Replace(v)
	}

	msg := fmt.Sprintf("Ephemeral service %q ready at %s", spec.Name, svcURL)
	if !ready {
		msg = fmt.Sprintf("Waiting for ephemeral service %q (%s) pod to become ready", spec.Name, resName)
	}

	return Result{
		Name:             spec.Name,
		ServiceName:      resName,
		Host:             host,
		URL:              svcURL,
		AuthSecretName:   effectiveAuthSecret,
		GeneratedSecrets: genSecrets,
		InjectEnv:        injectEnv,
		Services:         append([]string(nil), spec.Services...),
		Ready:            ready,
		Message:          msg,
	}, nil
}

func (p *Provisioner) reconcileDeployment(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, name string,
	labels, selLabels map[string]string,
	tpl corev1.PodTemplateSpec,
) (bool, error) {
	replicas := int32(1)
	tplHash := computePodTemplateHash(tpl)
	var ready bool

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &appsv1.Deployment{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(getErr) {
			dep := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:        name,
					Namespace:   ns,
					Labels:      labels,
					Annotations: map[string]string{annotationTemplateHash: tplHash},
				},
				Spec: appsv1.DeploymentSpec{
					Replicas: &replicas,
					Selector: &metav1.LabelSelector{MatchLabels: selLabels},
					Template: tpl,
				},
			}
			p.setOwnerRef(preview, dep)
			ready = false
			return c.Create(ctx, dep)
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Deployment", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}

		prevHash := ""
		if existing.Annotations != nil {
			prevHash = existing.Annotations[annotationTemplateHash]
		}
		if prevHash == tplHash && existing.Spec.Replicas != nil && *existing.Spec.Replicas == replicas {
			ready = existing.Status.ReadyReplicas >= replicas &&
				existing.Status.UpdatedReplicas >= replicas &&
				(existing.Generation == 0 || existing.Status.ObservedGeneration >= existing.Generation)
			return nil
		}

		existing.Labels = labels
		if existing.Annotations == nil {
			existing.Annotations = map[string]string{}
		}
		existing.Annotations[annotationTemplateHash] = tplHash
		existing.Spec.Replicas = &replicas
		existing.Spec.Template = tpl
		p.setOwnerRef(preview, existing)
		ready = false
		return c.Update(ctx, existing)
	})
	return ready, err
}

func (p *Provisioner) reconcileService(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, name string,
	labels, selLabels map[string]string,
	ports []corev1.ServicePort,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.Service{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(getErr) {
			svc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    labels,
				},
				Spec: corev1.ServiceSpec{
					Type:     corev1.ServiceTypeClusterIP,
					Selector: selLabels,
					Ports:    ports,
				},
			}
			p.setOwnerRef(preview, svc)
			return c.Create(ctx, svc)
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Service", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = labels
		existing.Spec.Selector = selLabels
		existing.Spec.Ports = ports
		p.setOwnerRef(preview, existing)
		return c.Update(ctx, existing)
	})
}

func (p *Provisioner) reconcileNetworkPolicy(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, name string,
	labels, selLabels map[string]string,
	ports []corev1.ServicePort,
	allowedNamespaces []string,
) error {
	npPorts := make([]networkingv1.NetworkPolicyPort, 0, len(ports))
	for _, sp := range ports {
		proto := sp.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		pt := intstr.FromInt32(sp.Port)
		npPorts = append(npPorts, networkingv1.NetworkPolicyPort{
			Protocol: &proto,
			Port:     &pt,
		})
	}

	peers := []networkingv1.NetworkPolicyPeer{
		{
			PodSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"klados.io/environment": preview.Name,
				},
			},
		},
	}
	seenNS := map[string]struct{}{}
	for _, allowedNS := range allowedNamespaces {
		trimmed := strings.TrimSpace(allowedNS)
		if trimmed == "" {
			continue
		}
		if _, dup := seenNS[trimmed]; dup {
			continue
		}
		seenNS[trimmed] = struct{}{}
		peers = append(peers, networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"kubernetes.io/metadata.name": trimmed,
				},
			},
		})
	}

	desiredSpec := networkingv1.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{MatchLabels: selLabels},
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		Ingress: []networkingv1.NetworkPolicyIngressRule{
			{
				From:  peers,
				Ports: npPorts,
			},
		},
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &networkingv1.NetworkPolicy{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(getErr) {
			np := &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    labels,
				},
				Spec: desiredSpec,
			}
			p.setOwnerRef(preview, np)
			return c.Create(ctx, np)
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("NetworkPolicy", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = labels
		existing.Spec = desiredSpec
		p.setOwnerRef(preview, existing)
		return c.Update(ctx, existing)
	})
}

func (p *Provisioner) reconcileSecret(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, name string,
	labels map[string]string,
	data map[string][]byte,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.Secret{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(getErr) {
			sec := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    labels,
				},
				Type: corev1.SecretTypeOpaque,
				Data: data,
			}
			p.setOwnerRef(preview, sec)
			return c.Create(ctx, sec)
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Secret", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = labels
		existing.Data = data
		p.setOwnerRef(preview, existing)
		return c.Update(ctx, existing)
	})
}

func (p *Provisioner) reconcileConfigMap(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, name string,
	labels map[string]string,
	data map[string]string,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.ConfigMap{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(getErr) {
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    labels,
				},
				Data: data,
			}
			p.setOwnerRef(preview, cm)
			return c.Create(ctx, cm)
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("ConfigMap", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = labels
		existing.Data = data
		p.setOwnerRef(preview, existing)
		return c.Update(ctx, existing)
	})
}

func (p *Provisioner) deleteOwnedConfigMap(ctx context.Context, c client.Client, previewName, ns, name string) error {
	obj := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	if err := assertOwnedByPreview("ConfigMap", obj, previewName); err != nil {
		return err
	}
	return client.IgnoreNotFound(c.Delete(ctx, obj))
}

func (p *Provisioner) deleteOwnedSecret(ctx context.Context, c client.Client, previewName, ns, name string) error {
	obj := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	if err := assertOwnedByPreview("Secret", obj, previewName); err != nil {
		return err
	}
	return client.IgnoreNotFound(c.Delete(ctx, obj))
}

func (p *Provisioner) deleteOwnedNetworkPolicy(ctx context.Context, c client.Client, previewName, ns, name string) error {
	obj := &networkingv1.NetworkPolicy{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	if err := assertOwnedByPreview("NetworkPolicy", obj, previewName); err != nil {
		return err
	}
	return client.IgnoreNotFound(c.Delete(ctx, obj))
}

// TeardownStale removes ephemeral service resources belonging to this preview whose logical
// service name is not present in keepNames.
func (p *Provisioner) TeardownStale(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	keepNames map[string]struct{},
) error {
	ns := preview.Spec.BaseNamespace
	listOpts := []client.ListOption{
		client.InNamespace(ns),
		client.MatchingLabels{
			"app.kubernetes.io/managed-by": "klados",
			"klados.io/environment":        preview.Name,
			"klados.io/component":          ComponentLabel,
		},
	}

	shouldDelete := func(l map[string]string) bool {
		if len(keepNames) == 0 {
			return true
		}
		_, keep := keepNames[l[ServiceNameLabel]]
		return !keep
	}

	deps := &appsv1.DeploymentList{}
	if err := c.List(ctx, deps, listOpts...); err != nil {
		return err
	}
	for i := range deps.Items {
		if shouldDelete(deps.Items[i].Labels) {
			if err := client.IgnoreNotFound(c.Delete(ctx, &deps.Items[i])); err != nil {
				return err
			}
		}
	}

	svcs := &corev1.ServiceList{}
	if err := c.List(ctx, svcs, listOpts...); err != nil {
		return err
	}
	for i := range svcs.Items {
		if shouldDelete(svcs.Items[i].Labels) {
			if err := client.IgnoreNotFound(c.Delete(ctx, &svcs.Items[i])); err != nil {
				return err
			}
		}
	}

	nps := &networkingv1.NetworkPolicyList{}
	if err := c.List(ctx, nps, listOpts...); err == nil {
		for i := range nps.Items {
			if shouldDelete(nps.Items[i].Labels) {
				if err := client.IgnoreNotFound(c.Delete(ctx, &nps.Items[i])); err != nil {
					return err
				}
			}
		}
	} else if !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) {
		return err
	}

	cms := &corev1.ConfigMapList{}
	if err := c.List(ctx, cms, listOpts...); err != nil {
		return err
	}
	for i := range cms.Items {
		if shouldDelete(cms.Items[i].Labels) {
			if err := client.IgnoreNotFound(c.Delete(ctx, &cms.Items[i])); err != nil {
				return err
			}
		}
	}

	secs := &corev1.SecretList{}
	if err := c.List(ctx, secs, listOpts...); err != nil {
		return err
	}
	for i := range secs.Items {
		if shouldDelete(secs.Items[i].Labels) {
			if err := client.IgnoreNotFound(c.Delete(ctx, &secs.Items[i])); err != nil {
				return err
			}
		}
	}

	return nil
}

// TeardownAll removes all ephemeral service resources created for this preview.
func (p *Provisioner) TeardownAll(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	return p.TeardownStale(ctx, c, preview, nil)
}
