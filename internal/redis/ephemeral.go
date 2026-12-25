package redis

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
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
	DefaultEphemeralImage  = "redis:7-alpine"
	annotationTemplateHash = "klados.io/template-hash"
)

func computePodTemplateHash(tpl corev1.PodTemplateSpec) string {
	b, _ := json.Marshal(tpl)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

func truncateKubeName(name string) string {
	if len(name) <= 63 {
		return name
	}
	h := sha256.Sum256([]byte(name))
	suffix := hex.EncodeToString(h[:4])
	return strings.TrimRight(name[:54], "-") + "-" + suffix
}

// EphemeralResult represents the state of a per-preview ephemeral Redis pod and Service.
type EphemeralResult struct {
	Ready       bool
	ServiceName string
	URL         string
	EnvVarName  string
	EnvVars     map[string]string
	Message     string
}

// EphemeralProvisioner manages a dedicated lightweight Redis Deployment, Service,
// per-preview password Secret, and isolating NetworkPolicy per PreviewEnvironment (D6, S5).
type EphemeralProvisioner struct {
	Scheme      *runtime.Scheme
	PodDefaults *poddefaults.Config
}

// NewEphemeralProvisioner returns a new EphemeralProvisioner.
func NewEphemeralProvisioner() *EphemeralProvisioner {
	return &EphemeralProvisioner{}
}

// EphemeralName returns the deterministic Deployment and Service name for a preview's ephemeral Redis.
func EphemeralName(previewName string) string {
	return truncateKubeName("redis-prev-" + previewName)
}

// EphemeralAuthSecretName returns the Secret name storing the per-preview ephemeral Redis password.
func EphemeralAuthSecretName(previewName string) string {
	return truncateKubeName("redis-prev-" + previewName + "-auth")
}

func (p *EphemeralProvisioner) effectiveImage(spec *previewv1alpha1.RedisSpec) string {
	var specImg string
	if spec != nil {
		specImg = spec.Image
	}
	return p.PodDefaults.EffectiveRedisImage(specImg, DefaultEphemeralImage)
}

func ephemeralSelectorLabels(previewName string) map[string]string {
	return map[string]string{
		"klados.io/environment": previewName,
		"klados.io/component":   "redis",
	}
}

func ephemeralManagedLabels(previewName string) map[string]string {
	labels := ephemeralSelectorLabels(previewName)
	labels["app.kubernetes.io/managed-by"] = "klados"
	return labels
}

func buildEphemeralRedisHost(preview *previewv1alpha1.PreviewEnvironment, svcName string) string {
	if preview.Namespace == preview.Spec.BaseNamespace {
		return svcName
	}
	return fmt.Sprintf("%s.%s.svc", svcName, preview.Spec.BaseNamespace)
}

func (p *EphemeralProvisioner) setOwnerRef(preview *previewv1alpha1.PreviewEnvironment, obj metav1.Object) {
	if preview == nil || obj == nil || p.Scheme == nil {
		return
	}
	if preview.Namespace != obj.GetNamespace() {
		return
	}
	_ = controllerutil.SetControllerReference(preview, obj, p.Scheme)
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

func deleteIfOwned(ctx context.Context, c client.Client, obj client.Object, kind, previewName string) error {
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if err := assertOwnedByPreview(kind, obj, previewName); err != nil {
		return nil
	}
	if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (p *EphemeralProvisioner) ensureAuthSecret(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (string, error) {
	ns := preview.Spec.BaseNamespace
	secName := EphemeralAuthSecretName(preview.Name)
	existing := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, existing)
	if err == nil {
		if ownerErr := assertOwnedByPreview("Secret", existing, preview.Name); ownerErr != nil {
			return "", ownerErr
		}
		if pass := string(existing.Data["password"]); pass != "" {
			return pass, nil
		}
		if pass := existing.StringData["password"]; pass != "" {
			return pass, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", err
	}

	b := make([]byte, 20)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate ephemeral redis password: %w", err)
	}
	pass := hex.EncodeToString(b)
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secName,
			Namespace: ns,
			Labels:    ephemeralManagedLabels(preview.Name),
		},
		Type: corev1.SecretTypeOpaque,
		StringData: map[string]string{
			"password": pass,
		},
	}
	p.setOwnerRef(preview, sec)
	if createErr := c.Create(ctx, sec); createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			if getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, existing); getErr == nil {
				if pw := string(existing.Data["password"]); pw != "" {
					return pw, nil
				}
				return existing.StringData["password"], nil
			}
		}
		return "", fmt.Errorf("create ephemeral redis auth secret %s: %w", secName, createErr)
	}
	return pass, nil
}

func defaultEphemeralResources(spec *previewv1alpha1.RedisSpec) corev1.ResourceRequirements {
	if spec != nil && spec.Resources != nil {
		return *spec.Resources.DeepCopy()
	}
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
	}
}

func buildRedisContainerCommand(spec *previewv1alpha1.RedisSpec, port int32, useAuth bool, authSecretName string) ([]string, []string, []corev1.EnvVar) {
	baseArgs := []string{"--save", "", "--appendonly", "no", "--port", fmt.Sprintf("%d", port)}
	if spec != nil && spec.MaxMemory != "" {
		baseArgs = append(baseArgs, "--maxmemory", spec.MaxMemory)
		policy := spec.MaxMemoryPolicy
		if policy == "" {
			policy = "noeviction"
		}
		baseArgs = append(baseArgs, "--maxmemory-policy", policy)
	} else if spec != nil && spec.MaxMemoryPolicy != "" {
		baseArgs = append(baseArgs, "--maxmemory-policy", spec.MaxMemoryPolicy)
	} else {
		// Default to noeviction so BullMQ jobs / queues are never silently evicted (D7).
		baseArgs = append(baseArgs, "--maxmemory", "192mb", "--maxmemory-policy", "noeviction")
	}
	if spec != nil && len(spec.ExtraArgs) > 0 {
		baseArgs = append(baseArgs, spec.ExtraArgs...)
	}

	if !useAuth {
		// Invoke redis-server directly so the official image's docker-entrypoint.sh never attempts
		// root chown/su-exec when Linux capabilities are dropped (P17).
		return []string{"redis-server"}, baseArgs, nil
	}

	// Pass password from Secret via environment variable so it is not stored in plaintext in Deployment args (S5).
	env := []corev1.EnvVar{
		{
			Name: "REDIS_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: authSecretName},
					Key:                  "password",
				},
			},
		},
	}
	cmd := []string{"/bin/sh", "-c", `exec redis-server "$@" --requirepass "$REDIS_PASSWORD"`, "--"}
	return cmd, baseArgs, env
}

// Provision reconciles the ephemeral Redis Deployment, ClusterIP Service, auth Secret, and NetworkPolicy.
func (p *EphemeralProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (EphemeralResult, error) {
	ns := preview.Spec.BaseNamespace
	name := EphemeralName(preview.Name)
	spec := preview.Spec.Redis
	port := effectivePort(spec)
	image := p.effectiveImage(spec)
	envVar := effectiveEnvVarName(spec)
	host := buildEphemeralRedisHost(preview, name)

	useAuth := spec.EffectiveAuth()
	var password string
	if useAuth {
		var err error
		password, err = p.ensureAuthSecret(ctx, c, preview)
		if err != nil {
			return EphemeralResult{}, err
		}
	}
	redisURL := buildRedisURL("redis", "", password, host, port, 0)
	envVars := buildRedisEnvVars(spec, redisURL)

	replicas := int32(1)
	selectorLabels := ephemeralSelectorLabels(preview.Name)
	managedLabels := ephemeralManagedLabels(preview.Name)

	// Run ephemeral Redis as non-root UID/GID 999 with matching fsGroup so it starts cleanly
	// with all Linux capabilities dropped regardless of auth mode (P17).
	redisUID := p.PodDefaults.EffectiveRedisUID()
	runAsNonRoot := true
	cmd, args, env := buildRedisContainerCommand(spec, port, useAuth, EphemeralAuthSecretName(preview.Name))
	podSpec := corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: &runAsNonRoot,
			RunAsUser:    &redisUID,
			RunAsGroup:   &redisUID,
			FSGroup:      &redisUID,
		},
		Containers: []corev1.Container{
			{
				Name:      "redis",
				Image:     image,
				Command:   cmd,
				Args:      args,
				Env:       env,
				Ports:     []corev1.ContainerPort{{Name: "redis", ContainerPort: port, Protocol: corev1.ProtocolTCP}},
				Resources: defaultEphemeralResources(spec),
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						TCPSocket: &corev1.TCPSocketAction{
							Port: intstr.FromInt32(port),
						},
					},
					InitialDelaySeconds: 1,
					PeriodSeconds:       2,
				},
			},
		},
	}
	p.PodDefaults.Apply(&podSpec)
	poddefaults.ApplyHelperSecurityDefaults(&podSpec)

	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: managedLabels},
		Spec:       podSpec,
	}
	tplHash := computePodTemplateHash(template)

	desiredDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   ns,
			Labels:      managedLabels,
			Annotations: map[string]string{annotationTemplateHash: tplHash},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: selectorLabels},
			Template: template,
		},
	}
	p.setOwnerRef(preview, desiredDeploy)

	deployReady := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingDeploy := &appsv1.Deployment{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existingDeploy)
		if apierrors.IsNotFound(getErr) {
			deployReady = false
			return c.Create(ctx, desiredDeploy.DeepCopy())
		} else if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Deployment", existingDeploy, preview.Name); ownerErr != nil {
			return ownerErr
		}

		prevHash := ""
		if existingDeploy.Annotations != nil {
			prevHash = existingDeploy.Annotations[annotationTemplateHash]
		}
		templateChanged := prevHash != tplHash
		replicasChanged := existingDeploy.Spec.Replicas == nil || *existingDeploy.Spec.Replicas != replicas
		if !templateChanged && !replicasChanged {
			if existingDeploy.Generation > 0 && existingDeploy.Status.ObservedGeneration > 0 &&
				(existingDeploy.Status.ObservedGeneration < existingDeploy.Generation || existingDeploy.Status.UpdatedReplicas < 1) {
				deployReady = false
			} else {
				deployReady = existingDeploy.Status.AvailableReplicas >= 1 || existingDeploy.Status.ReadyReplicas >= 1
			}
			return nil
		}

		existingDeploy.Labels = managedLabels
		if existingDeploy.Annotations == nil {
			existingDeploy.Annotations = map[string]string{}
		}
		existingDeploy.Annotations[annotationTemplateHash] = tplHash
		existingDeploy.Spec.Replicas = &replicas
		existingDeploy.Spec.Template = template
		p.setOwnerRef(preview, existingDeploy)
		if updateErr := c.Update(ctx, existingDeploy); updateErr != nil {
			return updateErr
		}
		if prevHash == "" && existingDeploy.Status.ObservedGeneration == existingDeploy.Generation {
			deployReady = existingDeploy.Status.AvailableReplicas >= 1 || existingDeploy.Status.ReadyReplicas >= 1
		} else {
			deployReady = false
		}
		return nil
	})
	if err != nil {
		return EphemeralResult{}, fmt.Errorf("reconcile ephemeral redis deployment %s: %w", name, err)
	}

	desiredSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    managedLabels,
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: selectorLabels,
			Ports: []corev1.ServicePort{
				{
					Name:       "redis",
					Protocol:   corev1.ProtocolTCP,
					Port:       port,
					TargetPort: intstr.FromInt32(port),
				},
			},
		},
	}
	p.setOwnerRef(preview, desiredSvc)

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingSvc := &corev1.Service{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existingSvc)
		if apierrors.IsNotFound(getErr) {
			return c.Create(ctx, desiredSvc.DeepCopy())
		} else if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Service", existingSvc, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existingSvc.Labels = managedLabels
		existingSvc.Spec.Selector = selectorLabels
		existingSvc.Spec.Ports = desiredSvc.Spec.Ports
		p.setOwnerRef(preview, existingSvc)
		return c.Update(ctx, existingSvc)
	}); err != nil {
		return EphemeralResult{}, fmt.Errorf("reconcile ephemeral redis service %s: %w", name, err)
	}

	// Create NetworkPolicy isolating ephemeral Redis to pods belonging to this preview (S5).
	if spec.EffectiveNetworkPolicy() {
		if err := p.reconcileNetworkPolicy(ctx, c, preview, ns, name, port, selectorLabels, managedLabels); err != nil {
			return EphemeralResult{}, err
		}
	}

	msg := fmt.Sprintf("Waiting for ephemeral Redis Deployment %s to become ready", name)
	if deployReady {
		msg = fmt.Sprintf("Ephemeral Redis %s ready", name)
	}

	return EphemeralResult{
		Ready:       deployReady,
		ServiceName: name,
		URL:         redisURL,
		EnvVarName:  envVar,
		EnvVars:     envVars,
		Message:     msg,
	}, nil
}

func (p *EphemeralProvisioner) reconcileNetworkPolicy(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, name string,
	port int32,
	selectorLabels, managedLabels map[string]string,
) error {
	proto := corev1.ProtocolTCP
	pPort := intstr.FromInt32(port)
	desired := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    managedLabels,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: selectorLabels},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{
					Ports: []networkingv1.NetworkPolicyPort{
						{Protocol: &proto, Port: &pPort},
					},
					From: []networkingv1.NetworkPolicyPeer{
						{
							PodSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"klados.io/environment": preview.Name,
								},
							},
						},
					},
				},
			},
		},
	}
	p.setOwnerRef(preview, desired)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &networkingv1.NetworkPolicy{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(getErr) {
			return c.Create(ctx, desired.DeepCopy())
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("NetworkPolicy", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = managedLabels
		existing.Spec = desired.Spec
		p.setOwnerRef(preview, existing)
		return c.Update(ctx, existing)
	})
	// Gracefully ignore if cluster scheme or RBAC doesn't support NetworkPolicies.
	if apierrors.IsForbidden(err) || runtime.IsNotRegisteredError(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reconcile ephemeral redis NetworkPolicy %s: %w", name, err)
	}
	return nil
}

// Teardown deletes the ephemeral Redis Deployment, Service, auth Secret, and NetworkPolicy for the preview.
func (p *EphemeralProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace
	name := EphemeralName(preview.Name)

	if err := deleteIfOwned(ctx, c, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}, "Deployment", preview.Name); err != nil {
		return fmt.Errorf("delete ephemeral redis deployment %s: %w", name, err)
	}
	if err := deleteIfOwned(ctx, c, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}, "Service", preview.Name); err != nil {
		return fmt.Errorf("delete ephemeral redis service %s: %w", name, err)
	}
	if err := deleteIfOwned(ctx, c, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: EphemeralAuthSecretName(preview.Name)}}, "Secret", preview.Name); err != nil {
		return fmt.Errorf("delete ephemeral redis auth secret: %w", err)
	}
	if err := deleteIfOwned(ctx, c, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}, "NetworkPolicy", preview.Name); err != nil && !apierrors.IsForbidden(err) && !runtime.IsNotRegisteredError(err) {
		return fmt.Errorf("delete ephemeral redis networkpolicy %s: %w", name, err)
	}
	return nil
}
