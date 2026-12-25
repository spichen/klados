package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

// RoutingInfo summarizes the external and mesh routing endpoints computed for a preview service.
type RoutingInfo struct {
	PreviewURL    string
	RoutingHeader string
	MeshRouteName string
}

func subdomainRouteName(httpRouteRef, previewName string) string {
	return httpRouteRef + "-" + previewName
}

func meshRouteName(targetService, previewName string) string {
	return targetService + "-mesh-" + previewName
}

func effectiveHTTPRouteRef(preview *previewv1alpha1.PreviewEnvironment, svc previewv1alpha1.ServiceOverride) string {
	if svc.HTTPRouteRef != "" {
		return svc.HTTPRouteRef
	}
	if preview.Spec.Routing != nil {
		return preview.Spec.Routing.HTTPRouteRef
	}
	return ""
}

func effectiveSubdomainPrefix(preview *previewv1alpha1.PreviewEnvironment, svc previewv1alpha1.ServiceOverride, multiService bool) string {
	if svc.SubdomainPrefix != "" {
		return svc.SubdomainPrefix
	}
	if multiService {
		return preview.WorkloadNameFor(svc.TargetService)
	}
	return preview.Name
}

func servicePort(svc *corev1.Service) gatewayv1.PortNumber {
	if svc != nil && len(svc.Spec.Ports) > 0 {
		return gatewayv1.PortNumber(svc.Spec.Ports[0].Port)
	}
	return gatewayv1.PortNumber(80)
}

// reconcileServiceRouting patches the baseline Gateway API HTTPRoute for one service,
// creates a dedicated subdomain HTTPRoute when configured, and/or creates an east-west
// GAMMA mesh HTTPRoute targeting the baseline ClusterIP Service.
func reconcileServiceRouting(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineSvc *corev1.Service,
	multiService bool,
) (RoutingInfo, error) {
	headerName := preview.EffectiveHeaderName()
	headerValue := preview.EffectiveHeaderValue()
	routingHeader := fmt.Sprintf("%s: %s", headerName, headerValue)
	port := servicePort(baselineSvc)
	workloadName := preview.WorkloadNameFor(svc.TargetService)
	subPrefix := effectiveSubdomainPrefix(preview, svc, multiService)
	httpRouteRef := effectiveHTTPRouteRef(preview, svc)

	var previewURL string
	if httpRouteRef != "" && preview.Spec.Routing != nil && preview.Spec.Routing.BaseDomain != "" {
		mode := preview.EffectiveRoutingMode()
		if mode == previewv1alpha1.RoutingModeSubdomain || mode == previewv1alpha1.RoutingModeBoth {
			previewURL = fmt.Sprintf("https://%s.%s", subPrefix, preview.Spec.Routing.BaseDomain)
		} else {
			previewURL = fmt.Sprintf("https://%s", preview.Spec.Routing.BaseDomain)
		}
	} else {
		previewURL = fmt.Sprintf("http://%s.%s.svc:%d", workloadName, preview.Spec.BaseNamespace, port)
	}

	var createdMeshRoute string
	if svc.MeshRouting {
		meshName, err := reconcileMeshRoute(ctx, c, preview, svc, port, headerName, headerValue)
		if err != nil {
			return RoutingInfo{}, err
		}
		createdMeshRoute = meshName
	}

	if httpRouteRef == "" {
		return RoutingInfo{
			PreviewURL:    previewURL,
			RoutingHeader: routingHeader,
			MeshRouteName: createdMeshRoute,
		}, nil
	}

	ns := preview.Spec.BaseNamespace
	baseRoute := &gatewayv1.HTTPRoute{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: httpRouteRef}, baseRoute); err != nil {
		return RoutingInfo{}, fmt.Errorf("get baseline HTTPRoute %s/%s: %w", ns, httpRouteRef, err)
	}

	mode := preview.EffectiveRoutingMode()
	backendName := gatewayv1.ObjectName(workloadName)

	// Header-based routing: prepend/update a header-matching rule on the baseline HTTPRoute.
	if mode == previewv1alpha1.RoutingModeHeader || mode == previewv1alpha1.RoutingModeBoth {
		exact := gatewayv1.HeaderMatchExact
		previewRule := gatewayv1.HTTPRouteRule{
			Matches: []gatewayv1.HTTPRouteMatch{
				{
					Headers: []gatewayv1.HTTPHeaderMatch{
						{
							Type:  &exact,
							Name:  gatewayv1.HTTPHeaderName(headerName),
							Value: headerValue,
						},
					},
				},
			},
			BackendRefs: []gatewayv1.HTTPBackendRef{
				{
					BackendRef: gatewayv1.BackendRef{
						BackendObjectReference: gatewayv1.BackendObjectReference{
							Name: backendName,
							Port: &port,
						},
					},
				},
			},
		}

		baseRoute.Spec.Rules = upsertPreviewRule(baseRoute.Spec.Rules, string(backendName), previewRule)
		if err := c.Update(ctx, baseRoute); err != nil {
			return RoutingInfo{}, fmt.Errorf("patch HTTPRoute %s/%s: %w", ns, baseRoute.Name, err)
		}
	}

	// Subdomain-based routing: create/update a dedicated HTTPRoute matching <prefix>.<baseDomain>.
	if (mode == previewv1alpha1.RoutingModeSubdomain || mode == previewv1alpha1.RoutingModeBoth) &&
		preview.Spec.Routing != nil && preview.Spec.Routing.BaseDomain != "" {
		subName := subdomainRouteName(httpRouteRef, preview.Name)
		hostname := gatewayv1.Hostname(fmt.Sprintf("%s.%s", subPrefix, preview.Spec.Routing.BaseDomain))

		desired := &gatewayv1.HTTPRoute{
			ObjectMeta: metav1.ObjectMeta{
				Name:      subName,
				Namespace: ns,
				Labels:    previewManagedLabels(preview.Name, svc.TargetService),
			},
			Spec: gatewayv1.HTTPRouteSpec{
				CommonRouteSpec: baseRoute.Spec.CommonRouteSpec,
				Hostnames:       []gatewayv1.Hostname{hostname},
				Rules: []gatewayv1.HTTPRouteRule{
					{
						BackendRefs: []gatewayv1.HTTPBackendRef{
							{
								BackendRef: gatewayv1.BackendRef{
									BackendObjectReference: gatewayv1.BackendObjectReference{
										Name: backendName,
										Port: &port,
									},
								},
							},
						},
					},
				},
			},
		}

		existingSub := &gatewayv1.HTTPRoute{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: subName}, existingSub)
		if apierrors.IsNotFound(err) {
			if createErr := c.Create(ctx, desired); createErr != nil {
				return RoutingInfo{}, fmt.Errorf("create subdomain HTTPRoute %s: %w", subName, createErr)
			}
		} else if err != nil {
			return RoutingInfo{}, err
		} else {
			existingSub.Labels = desired.Labels
			existingSub.Spec = desired.Spec
			if updateErr := c.Update(ctx, existingSub); updateErr != nil {
				return RoutingInfo{}, fmt.Errorf("update subdomain HTTPRoute %s: %w", subName, updateErr)
			}
		}
	}

	return RoutingInfo{
		PreviewURL:    previewURL,
		RoutingHeader: routingHeader,
		MeshRouteName: createdMeshRoute,
	}, nil
}

// reconcileMeshRoute creates or updates a GAMMA east-west HTTPRoute whose parentRef targets
// the baseline ClusterIP Service, routing traffic with the preview header to the preview Service
// and falling back to the baseline Service.
func reconcileMeshRoute(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	port gatewayv1.PortNumber,
	headerName string,
	headerValue string,
) (string, error) {
	ns := preview.Spec.BaseNamespace
	name := meshRouteName(svc.TargetService, preview.Name)
	workloadName := preview.WorkloadNameFor(svc.TargetService)

	coreGroup := gatewayv1.Group("")
	serviceKind := gatewayv1.Kind("Service")
	exact := gatewayv1.HeaderMatchExact
	labels := previewManagedLabels(preview.Name, svc.TargetService)
	labels["preview.dev/route-type"] = "gamma-mesh"

	desired := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    labels,
		},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{
				ParentRefs: []gatewayv1.ParentReference{
					{
						Group: &coreGroup,
						Kind:  &serviceKind,
						Name:  gatewayv1.ObjectName(svc.TargetService),
						Port:  &port,
					},
				},
			},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches: []gatewayv1.HTTPRouteMatch{
						{
							Headers: []gatewayv1.HTTPHeaderMatch{
								{
									Type:  &exact,
									Name:  gatewayv1.HTTPHeaderName(headerName),
									Value: headerValue,
								},
							},
						},
					},
					BackendRefs: []gatewayv1.HTTPBackendRef{
						{
							BackendRef: gatewayv1.BackendRef{
								BackendObjectReference: gatewayv1.BackendObjectReference{
									Name: gatewayv1.ObjectName(workloadName),
									Port: &port,
								},
							},
						},
					},
				},
				{
					BackendRefs: []gatewayv1.HTTPBackendRef{
						{
							BackendRef: gatewayv1.BackendRef{
								BackendObjectReference: gatewayv1.BackendObjectReference{
									Name: gatewayv1.ObjectName(svc.TargetService),
									Port: &port,
								},
							},
						},
					},
				},
			},
		},
	}

	existing := &gatewayv1.HTTPRoute{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
	if apierrors.IsNotFound(err) {
		if createErr := c.Create(ctx, desired); createErr != nil {
			return "", fmt.Errorf("create GAMMA mesh HTTPRoute %s: %w", name, createErr)
		}
		return name, nil
	} else if err != nil {
		return "", err
	}

	existing.Labels = desired.Labels
	existing.Spec = desired.Spec
	if updateErr := c.Update(ctx, existing); updateErr != nil {
		return "", fmt.Errorf("update GAMMA mesh HTTPRoute %s: %w", name, updateErr)
	}
	return name, nil
}

// cleanupRouting removes injected rules from all patched baseline HTTPRoutes and deletes all subdomain and GAMMA mesh HTTPRoutes.
func cleanupRouting(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace

	for _, svc := range preview.EffectiveServices() {
		if svc.MeshRouting {
			meshRoute := &gatewayv1.HTTPRoute{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: ns,
					Name:      meshRouteName(svc.TargetService, preview.Name),
				},
			}
			if err := c.Delete(ctx, meshRoute); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete GAMMA mesh HTTPRoute: %w", err)
			}
		}

		httpRouteRef := effectiveHTTPRouteRef(preview, svc)
		if httpRouteRef == "" {
			continue
		}
		backendName := preview.WorkloadNameFor(svc.TargetService)

		baseRoute := &gatewayv1.HTTPRoute{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: httpRouteRef}, baseRoute)
		if err == nil {
			filtered := removePreviewRule(baseRoute.Spec.Rules, backendName)
			if len(filtered) != len(baseRoute.Spec.Rules) {
				baseRoute.Spec.Rules = filtered
				if updateErr := c.Update(ctx, baseRoute); updateErr != nil {
					return fmt.Errorf("remove rule from HTTPRoute %s/%s: %w", ns, baseRoute.Name, updateErr)
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return err
		}

		subRoute := &gatewayv1.HTTPRoute{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: ns,
				Name:      subdomainRouteName(httpRouteRef, preview.Name),
			},
		}
		if err := c.Delete(ctx, subRoute); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete subdomain HTTPRoute: %w", err)
		}
	}

	// Also clean up any labeled subdomain HTTPRoutes in case services changed over time.
	subRoutes := &gatewayv1.HTTPRouteList{}
	if err := c.List(ctx, subRoutes, client.InNamespace(ns), client.MatchingLabels(previewEnvLabels(preview.Name))); err == nil {
		for i := range subRoutes.Items {
			if delErr := c.Delete(ctx, &subRoutes.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
				return delErr
			}
		}
	}

	return nil
}

func upsertPreviewRule(rules []gatewayv1.HTTPRouteRule, backendName string, newRule gatewayv1.HTTPRouteRule) []gatewayv1.HTTPRouteRule {
	for i, r := range rules {
		if ruleTargetsBackend(r, backendName) {
			rules[i] = newRule
			return rules
		}
	}
	// Prepend so the preview rule is evaluated before the default baseline fallback rule.
	return append([]gatewayv1.HTTPRouteRule{newRule}, rules...)
}

func removePreviewRule(rules []gatewayv1.HTTPRouteRule, backendName string) []gatewayv1.HTTPRouteRule {
	out := make([]gatewayv1.HTTPRouteRule, 0, len(rules))
	for _, r := range rules {
		if !ruleTargetsBackend(r, backendName) {
			out = append(out, r)
		}
	}
	return out
}

func ruleTargetsBackend(rule gatewayv1.HTTPRouteRule, backendName string) bool {
	for _, ref := range rule.BackendRefs {
		if string(ref.Name) == backendName {
			return true
		}
	}
	return false
}
