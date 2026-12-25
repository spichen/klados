package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

func previewEnvLabels(previewName string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/managed-by": "preview-op",
		"preview.dev/environment":      previewName,
	}
}

func previewSelectorLabels(previewName, targetService string) map[string]string {
	return map[string]string{
		"preview.dev/environment": previewName,
		"preview.dev/service":     targetService,
	}
}

func previewManagedLabels(previewName, targetService string) map[string]string {
	labels := previewSelectorLabels(previewName, targetService)
	labels["app.kubernetes.io/managed-by"] = "preview-op"
	return labels
}

// reconcileSecret creates or updates the shared per-preview Secret holding DATABASE_URL and REDIS_URL.
func reconcileSecret(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, secretData map[string]string) error {
	ns := preview.Spec.BaseNamespace
	name := preview.SecretName()

	existing := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
	if apierrors.IsNotFound(err) {
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: ns,
				Labels:    previewEnvLabels(preview.Name),
			},
			Type:       corev1.SecretTypeOpaque,
			StringData: secretData,
		}
		return c.Create(ctx, sec)
	} else if err != nil {
		return err
	}

	if existing.Data == nil {
		existing.Data = map[string][]byte{}
	}
	for k, v := range secretData {
		existing.Data[k] = []byte(v)
	}
	return c.Update(ctx, existing)
}

// reconcileDeployment clones one baseline Deployment with the preview image, isolated labels, and injected env vars.
// Returns true when at least one up-to-date preview replica is available.
func reconcileDeployment(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baseline *appsv1.Deployment,
	secretEnvKeys []string,
) (bool, error) {
	ns := preview.Spec.BaseNamespace
	workloadName := preview.WorkloadNameFor(svc.TargetService)
	replicas := int32(1)
	selectorLabels := previewSelectorLabels(preview.Name, svc.TargetService)
	managedLabels := previewManagedLabels(preview.Name, svc.TargetService)

	podSpec := baseline.Spec.Template.Spec.DeepCopy()
	if len(podSpec.Containers) == 0 {
		return false, fmt.Errorf("baseline deployment %s/%s has no containers", ns, baseline.Name)
	}

	targetIdx := -1
	if svc.ContainerName != "" {
		for i := range podSpec.Containers {
			if podSpec.Containers[i].Name == svc.ContainerName {
				targetIdx = i
				break
			}
		}
		if targetIdx < 0 {
			return false, fmt.Errorf("container %q not found in baseline deployment %s/%s", svc.ContainerName, ns, baseline.Name)
		}
	} else {
		targetIdx = 0
	}

	podSpec.Containers[targetIdx].Image = svc.Image

	// Inject PREVIEW_ID, secret env vars (DATABASE_URL, REDIS_URL), global overrides, and per-service overrides.
	env := upsertEnvVar(podSpec.Containers[targetIdx].Env, corev1.EnvVar{
		Name:  "PREVIEW_ID",
		Value: preview.Name,
	})
	for _, key := range secretEnvKeys {
		env = upsertEnvVar(env, corev1.EnvVar{
			Name: key,
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: preview.SecretName()},
					Key:                  key,
				},
			},
		})
	}
	for _, override := range preview.Spec.EnvOverrides {
		env = upsertEnvVar(env, corev1.EnvVar{
			Name:  override.Name,
			Value: override.Value,
		})
	}
	for _, override := range svc.EnvOverrides {
		env = upsertEnvVar(env, corev1.EnvVar{
			Name:  override.Name,
			Value: override.Value,
		})
	}
	podSpec.Containers[targetIdx].Env = env

	desired := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      workloadName,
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
				Spec: *podSpec,
			},
		},
	}

	existing := &appsv1.Deployment{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: workloadName}, existing)
	if apierrors.IsNotFound(err) {
		if createErr := c.Create(ctx, desired); createErr != nil {
			return false, fmt.Errorf("create preview deployment %s: %w", workloadName, createErr)
		}
		return false, nil
	} else if err != nil {
		return false, err
	}

	// Update mutable fields (replicas & pod template). Selector is immutable.
	existing.Labels = managedLabels
	existing.Spec.Replicas = &replicas
	existing.Spec.Template = desired.Spec.Template
	if updateErr := c.Update(ctx, existing); updateErr != nil {
		return false, fmt.Errorf("update preview deployment %s: %w", workloadName, updateErr)
	}

	if existing.Generation > 0 && existing.Status.ObservedGeneration > 0 {
		if existing.Status.ObservedGeneration < existing.Generation || existing.Status.UpdatedReplicas < 1 {
			return false, nil
		}
	}
	return existing.Status.AvailableReplicas >= 1 || existing.Status.ReadyReplicas >= 1, nil
}

// reconcileService creates or updates a ClusterIP Service selecting one preview service's pods.
func reconcileService(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineSvc *corev1.Service,
) error {
	ns := preview.Spec.BaseNamespace
	svcName := preview.WorkloadNameFor(svc.TargetService)

	ports := make([]corev1.ServicePort, len(baselineSvc.Spec.Ports))
	for i, p := range baselineSvc.Spec.Ports {
		ports[i] = corev1.ServicePort{
			Name:        p.Name,
			Protocol:    p.Protocol,
			Port:        p.Port,
			TargetPort:  p.TargetPort,
			AppProtocol: p.AppProtocol,
		}
	}

	existing := &corev1.Service{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: svcName}, existing)
	if apierrors.IsNotFound(err) {
		newSvc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      svcName,
				Namespace: ns,
				Labels:    previewManagedLabels(preview.Name, svc.TargetService),
			},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: previewSelectorLabels(preview.Name, svc.TargetService),
				Ports:    ports,
			},
		}
		return c.Create(ctx, newSvc)
	} else if err != nil {
		return err
	}

	existing.Labels = previewManagedLabels(preview.Name, svc.TargetService)
	existing.Spec.Selector = previewSelectorLabels(preview.Name, svc.TargetService)
	existing.Spec.Ports = ports
	return c.Update(ctx, existing)
}

// cleanupWorkloads deletes all preview Deployments, Services, and the shared Secret for this preview.
func cleanupWorkloads(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace
	matchLabels := client.MatchingLabels(previewEnvLabels(preview.Name))

	deploys := &appsv1.DeploymentList{}
	if err := c.List(ctx, deploys, client.InNamespace(ns), matchLabels); err == nil {
		for i := range deploys.Items {
			if delErr := c.Delete(ctx, &deploys.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
				return delErr
			}
		}
	}

	svcs := &corev1.ServiceList{}
	if err := c.List(ctx, svcs, client.InNamespace(ns), matchLabels); err == nil {
		for i := range svcs.Items {
			if delErr := c.Delete(ctx, &svcs.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
				return delErr
			}
		}
	}

	// Also delete by deterministic names in case labels were modified.
	for _, svc := range preview.EffectiveServices() {
		workloadName := preview.WorkloadNameFor(svc.TargetService)
		_ = c.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: workloadName}})
		_ = c.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: workloadName}})
	}

	if err := c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: preview.SecretName()}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func upsertEnvVar(envs []corev1.EnvVar, target corev1.EnvVar) []corev1.EnvVar {
	for i := range envs {
		if envs[i].Name == target.Name {
			envs[i] = target
			return envs
		}
	}
	return append(envs, target)
}
