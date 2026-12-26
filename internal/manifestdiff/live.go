package manifestdiff

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

// FetchLiveBaseline loads the corresponding live baseline resources from the cluster namespace
// for every supported resource present in head, normalizing K8s API-server defaults against head
// so users can run `klados up --manifests pr.yaml` without providing `--base-manifests`.
func FetchLiveBaseline(ctx context.Context, c client.Client, ns string, head *ManifestSet) (*ManifestSet, error) {
	base := NewManifestSet()
	if head == nil || c == nil {
		return base, nil
	}

	for name, hDep := range head.Deployments {
		live := &appsv1.Deployment{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, live)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fetch live Deployment %s/%s: %w", ns, name, err)
		}
		normalizeLivePodSpecAgainstHead(&live.Spec.Template.Spec, &hDep.Spec.Template.Spec)
		base.Deployments[name] = live
	}

	for name, hSts := range head.StatefulSets {
		live := &appsv1.StatefulSet{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, live)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fetch live StatefulSet %s/%s: %w", ns, name, err)
		}
		normalizeLivePodSpecAgainstHead(&live.Spec.Template.Spec, &hSts.Spec.Template.Spec)
		base.StatefulSets[name] = live
	}

	for name := range head.Services {
		live := &corev1.Service{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, live)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fetch live Service %s/%s: %w", ns, name, err)
		}
		base.Services[name] = live
	}

	for name := range head.ConfigMaps {
		live := &corev1.ConfigMap{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, live)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fetch live ConfigMap %s/%s: %w", ns, name, err)
		}
		base.ConfigMaps[name] = live
	}

	for name := range head.HTTPRoutes {
		live := &gatewayv1.HTTPRoute{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, live)
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fetch live HTTPRoute %s/%s: %w", ns, name, err)
		}
		base.HTTPRoutes[name] = live
	}

	return base, nil
}

// normalizeLivePodSpecAgainstHead strips Kubernetes API-server defaulted fields from a live PodSpec
// whenever the rendered head manifest omitted those fields, avoiding spurious diff noise.
func normalizeLivePodSpecAgainstHead(live, head *corev1.PodSpec) {
	if live == nil || head == nil {
		return
	}
	if head.RestartPolicy == "" && live.RestartPolicy == corev1.RestartPolicyAlways {
		live.RestartPolicy = ""
	}
	if head.DNSPolicy == "" && live.DNSPolicy == corev1.DNSClusterFirst {
		live.DNSPolicy = ""
	}
	if head.SchedulerName == "" && live.SchedulerName == corev1.DefaultSchedulerName {
		live.SchedulerName = ""
	}
	if head.TerminationGracePeriodSeconds == nil && live.TerminationGracePeriodSeconds != nil && *live.TerminationGracePeriodSeconds == 30 {
		live.TerminationGracePeriodSeconds = nil
	}
	if head.SecurityContext == nil && live.SecurityContext != nil && jsonEqual(live.SecurityContext, &corev1.PodSecurityContext{}) {
		live.SecurityContext = nil
	}
	if head.ServiceAccountName == "" {
		live.ServiceAccountName = ""
		live.DeprecatedServiceAccount = ""
	}

	normalizeContainers := func(liveCtrs, headCtrs []corev1.Container) {
		headByName := make(map[string]*corev1.Container, len(headCtrs))
		for i := range headCtrs {
			headByName[headCtrs[i].Name] = &headCtrs[i]
		}
		for i := range liveCtrs {
			lc := &liveCtrs[i]
			hc := headByName[lc.Name]
			if hc == nil {
				continue
			}
			if hc.TerminationMessagePath == "" && lc.TerminationMessagePath == corev1.TerminationMessagePathDefault {
				lc.TerminationMessagePath = ""
			}
			if hc.TerminationMessagePolicy == "" && lc.TerminationMessagePolicy == corev1.TerminationMessageReadFile {
				lc.TerminationMessagePolicy = ""
			}
			if hc.ImagePullPolicy == "" {
				lc.ImagePullPolicy = ""
			}
			if len(hc.Ports) > 0 {
				headPorts := map[int32]corev1.ContainerPort{}
				for _, hp := range hc.Ports {
					headPorts[hp.ContainerPort] = hp
				}
				for j := range lc.Ports {
					if hp, ok := headPorts[lc.Ports[j].ContainerPort]; ok && hp.Protocol == "" && lc.Ports[j].Protocol == corev1.ProtocolTCP {
						lc.Ports[j].Protocol = ""
					}
				}
			}
		}
	}
	normalizeContainers(live.Containers, head.Containers)
	normalizeContainers(live.InitContainers, head.InitContainers)

	headVols := make(map[string]*corev1.Volume, len(head.Volumes))
	for i := range head.Volumes {
		headVols[head.Volumes[i].Name] = &head.Volumes[i]
	}
	for i := range live.Volumes {
		lv := &live.Volumes[i]
		hv := headVols[lv.Name]
		if hv == nil {
			continue
		}
		if lv.ConfigMap != nil && hv.ConfigMap != nil && hv.ConfigMap.DefaultMode == nil && lv.ConfigMap.DefaultMode != nil && *lv.ConfigMap.DefaultMode == corev1.ConfigMapVolumeSourceDefaultMode {
			lv.ConfigMap.DefaultMode = nil
		}
		if lv.Secret != nil && hv.Secret != nil && hv.Secret.DefaultMode == nil && lv.Secret.DefaultMode != nil && *lv.Secret.DefaultMode == corev1.SecretVolumeSourceDefaultMode {
			lv.Secret.DefaultMode = nil
		}
	}
}
