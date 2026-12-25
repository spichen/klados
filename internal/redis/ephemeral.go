package redis

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

const (
	DefaultEphemeralImage = "redis:7-alpine"
)

// EphemeralResult represents the state of a per-preview ephemeral Redis pod and Service.
type EphemeralResult struct {
	Ready       bool
	ServiceName string
	URL         string
	EnvVarName  string
	Message     string
}

// EphemeralProvisioner manages a dedicated lightweight Redis Deployment + Service
// per PreviewEnvironment, avoiding Pub/Sub cross-talk and logical DB limits.
type EphemeralProvisioner struct{}

// NewEphemeralProvisioner returns a new EphemeralProvisioner.
func NewEphemeralProvisioner() *EphemeralProvisioner {
	return &EphemeralProvisioner{}
}

// EphemeralName returns the deterministic Deployment and Service name for a preview's ephemeral Redis.
func EphemeralName(previewName string) string {
	return "redis-prev-" + previewName
}

func effectiveEphemeralImage(spec *previewv1alpha1.RedisSpec) string {
	if spec != nil && spec.Image != "" {
		return spec.Image
	}
	return DefaultEphemeralImage
}

func ephemeralSelectorLabels(previewName string) map[string]string {
	return map[string]string{
		"preview.dev/environment": previewName,
		"preview.dev/component":   "redis",
	}
}

func ephemeralManagedLabels(previewName string) map[string]string {
	labels := ephemeralSelectorLabels(previewName)
	labels["app.kubernetes.io/managed-by"] = "preview-op"
	return labels
}

func buildEphemeralRedisHost(preview *previewv1alpha1.PreviewEnvironment, svcName string) string {
	if preview.Namespace == preview.Spec.BaseNamespace {
		return svcName
	}
	return fmt.Sprintf("%s.%s.svc", svcName, preview.Spec.BaseNamespace)
}

// Provision reconciles the ephemeral Redis Deployment and ClusterIP Service, returning Ready=true once available.
func (p *EphemeralProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (EphemeralResult, error) {
	ns := preview.Spec.BaseNamespace
	name := EphemeralName(preview.Name)
	port := effectivePort(preview.Spec.Redis)
	image := effectiveEphemeralImage(preview.Spec.Redis)
	envVar := effectiveEnvVarName(preview.Spec.Redis)
	host := buildEphemeralRedisHost(preview, name)
	url := fmt.Sprintf("redis://%s:%d/0", host, port)

	replicas := int32(1)
	selectorLabels := ephemeralSelectorLabels(preview.Name)
	managedLabels := ephemeralManagedLabels(preview.Name)

	desiredDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    managedLabels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: selectorLabels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: managedLabels,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "redis",
							Image: image,
							Args:  []string{"--save", "", "--appendonly", "no"},
							Ports: []corev1.ContainerPort{
								{
									Name:          "redis",
									ContainerPort: port,
									Protocol:      corev1.ProtocolTCP,
								},
							},
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("50m"),
									corev1.ResourceMemory: resource.MustParse("32Mi"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("250m"),
									corev1.ResourceMemory: resource.MustParse("128Mi"),
								},
							},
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
				},
			},
		},
	}

	deployReady := false
	existingDeploy := &appsv1.Deployment{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existingDeploy)
	if apierrors.IsNotFound(err) {
		if createErr := c.Create(ctx, desiredDeploy); createErr != nil {
			return EphemeralResult{}, fmt.Errorf("create ephemeral redis deployment %s: %w", name, createErr)
		}
	} else if err != nil {
		return EphemeralResult{}, err
	} else {
		existingDeploy.Labels = managedLabels
		existingDeploy.Spec.Replicas = &replicas
		existingDeploy.Spec.Template = desiredDeploy.Spec.Template
		if updateErr := c.Update(ctx, existingDeploy); updateErr != nil {
			return EphemeralResult{}, fmt.Errorf("update ephemeral redis deployment %s: %w", name, updateErr)
		}
		if existingDeploy.Generation > 0 && existingDeploy.Status.ObservedGeneration > 0 &&
			(existingDeploy.Status.ObservedGeneration < existingDeploy.Generation || existingDeploy.Status.UpdatedReplicas < 1) {
			deployReady = false
		} else {
			deployReady = existingDeploy.Status.AvailableReplicas >= 1 || existingDeploy.Status.ReadyReplicas >= 1
		}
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

	existingSvc := &corev1.Service{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existingSvc)
	if apierrors.IsNotFound(err) {
		if createErr := c.Create(ctx, desiredSvc); createErr != nil {
			return EphemeralResult{}, fmt.Errorf("create ephemeral redis service %s: %w", name, createErr)
		}
	} else if err != nil {
		return EphemeralResult{}, err
	} else {
		existingSvc.Labels = managedLabels
		existingSvc.Spec.Selector = selectorLabels
		existingSvc.Spec.Ports = desiredSvc.Spec.Ports
		if updateErr := c.Update(ctx, existingSvc); updateErr != nil {
			return EphemeralResult{}, fmt.Errorf("update ephemeral redis service %s: %w", name, updateErr)
		}
	}

	msg := fmt.Sprintf("Waiting for ephemeral Redis Deployment %s to become ready", name)
	if deployReady {
		msg = fmt.Sprintf("Ephemeral Redis %s ready", name)
	}

	return EphemeralResult{
		Ready:       deployReady,
		ServiceName: name,
		URL:         url,
		EnvVarName:  envVar,
		Message:     msg,
	}, nil
}

// Teardown deletes the ephemeral Redis Deployment and Service for the preview.
func (p *EphemeralProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace
	name := EphemeralName(preview.Name)

	if err := c.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ephemeral redis deployment %s: %w", name, err)
	}
	if err := c.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ephemeral redis service %s: %w", name, err)
	}
	return nil
}
