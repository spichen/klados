package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

// RoutingInfo summarizes the external and mesh routing endpoints computed for a preview service.
type RoutingInfo struct {
	PreviewURL    string
	RoutingHeader string
	MeshRouteName string
}

func safeRouteName(parts ...string) string {
	name := strings.Join(parts, "-")
	if len(name) <= 253 {
		return name
	}
	h := sha256.Sum256([]byte(name))
	suffix := hex.EncodeToString(h[:4])
	return name[:244] + "-" + suffix
}

func headerRouteName(httpRouteRef, previewName string) string {
	return safeRouteName(httpRouteRef, "hdr", previewName)
}

func unifiedSubdomainRouteName(httpRouteRef, previewName string) string {
	return safeRouteName(httpRouteRef, "sub", previewName)
}

func serviceSubdomainRouteName(httpRouteRef, targetService, previewName string) string {
	return safeRouteName(httpRouteRef, targetService, "sub", previewName)
}

func meshRouteName(targetService, previewName string) string {
	return safeRouteName(targetService, "mesh", previewName)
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

func effectiveUnifiedSubdomainPrefix(preview *previewv1alpha1.PreviewEnvironment) string {
	if preview.Spec.Routing != nil && preview.Spec.Routing.SubdomainPrefix != "" {
		return preview.Spec.Routing.SubdomainPrefix
	}
	return preview.Name
}

func isUnifiedSubdomain(preview *previewv1alpha1.PreviewEnvironment, groupSvcs []previewv1alpha1.ServiceOverride) bool {
	if preview.Spec.Routing != nil && preview.Spec.Routing.UnifiedSubdomain != nil {
		return *preview.Spec.Routing.UnifiedSubdomain
	}
	// If multiple services share the same baseline HTTPRoute and none sets a per-service subdomainPrefix,
	// default to unified subdomain so paths like / and /api work together on one origin.
	if len(groupSvcs) > 1 {
		for _, s := range groupSvcs {
			if s.SubdomainPrefix != "" {
				return false
			}
		}
		return true
	}
	return false
}

func servicePort(svc *corev1.Service) gatewayv1.PortNumber {
	if svc != nil && len(svc.Spec.Ports) > 0 {
		return gatewayv1.PortNumber(svc.Spec.Ports[0].Port)
	}
	return gatewayv1.PortNumber(80)
}

// deriveScheme inspects the parent Gateway listener protocol (falling back to https).
func deriveScheme(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, baseRoute *gatewayv1.HTTPRoute) string {
	if preview.Spec.Routing != nil && preview.Spec.Routing.Scheme != "" {
		return preview.Spec.Routing.Scheme
	}
	if baseRoute == nil || len(baseRoute.Spec.ParentRefs) == 0 {
		return "https"
	}

	ns := preview.Spec.BaseNamespace
	for _, pref := range baseRoute.Spec.ParentRefs {
		if pref.Kind != nil && *pref.Kind != "Gateway" {
			continue
		}
		gwNs := ns
		if pref.Namespace != nil && string(*pref.Namespace) != "" {
			gwNs = string(*pref.Namespace)
		}
		gw := &gatewayv1.Gateway{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: gwNs, Name: string(pref.Name)}, gw); err != nil {
			continue
		}
		foundHTTP := false
		for _, l := range gw.Spec.Listeners {
			if pref.SectionName != nil && *pref.SectionName != "" && l.Name != *pref.SectionName {
				continue
			}
			if l.Protocol == gatewayv1.HTTPSProtocolType || l.Protocol == gatewayv1.TLSProtocolType {
				return "https"
			}
			if l.Protocol == gatewayv1.HTTPProtocolType {
				foundHTTP = true
			}
		}
		if foundHTTP {
			return "http"
		}
	}
	return "https"
}

// buildPreviewHeaderMatch constructs either a W3C baggage RegularExpression match
// (for OpenTelemetry auto-propagation across multi-hop Cilium GAMMA routes) or an exact header match.
func buildPreviewHeaderMatch(preview *previewv1alpha1.PreviewEnvironment) (gatewayv1.HTTPHeaderMatch, string) {
	val := preview.EffectiveHeaderValue()
	if preview.EffectiveUseBaggage() {
		key := preview.EffectiveBaggageKey()
		regex := gatewayv1.HeaderMatchRegularExpression
		pattern := fmt.Sprintf(`(^|,\s*)%s=%s(,|;|$)`, regexp.QuoteMeta(key), regexp.QuoteMeta(val))
		return gatewayv1.HTTPHeaderMatch{
			Type:  &regex,
			Name:  gatewayv1.HTTPHeaderName("baggage"),
			Value: pattern,
		}, fmt.Sprintf("baggage: %s=%s", key, val)
	}
	exact := gatewayv1.HeaderMatchExact
	name := preview.EffectiveHeaderName()
	return gatewayv1.HTTPHeaderMatch{
		Type:  &exact,
		Name:  gatewayv1.HTTPHeaderName(name),
		Value: val,
	}, fmt.Sprintf("%s: %s", name, val)
}

func effectiveProxyBaseDomain(preview *previewv1alpha1.PreviewEnvironment) string {
	if preview.Spec.Routing == nil {
		return ""
	}
	if preview.Spec.Routing.ProxyBaseDomain != "" {
		return preview.Spec.Routing.ProxyBaseDomain
	}
	return preview.Spec.Routing.BaseDomain
}

// reconcileAllRouting creates separate preview HTTPRoutes (header, subdomain, and GAMMA mesh)
// without mutating baseline HTTPRoutes, preserving all baseline paths, filters, deny rules, and backend ports.
// It also deletes any stale preview HTTPRoutes left behind by removed services or routing mode changes.
func reconcileAllRouting(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	services []previewv1alpha1.ServiceOverride,
	baselineSvcs map[string]*corev1.Service,
) (map[string]RoutingInfo, error) {
	previewHeaderMatch, routingHeader := buildPreviewHeaderMatch(preview)
	mode := preview.EffectiveRoutingMode()
	multiService := len(services) > 1
	ns := preview.Spec.BaseNamespace

	results := make(map[string]RoutingInfo, len(services))
	desiredRoutes := make(map[string]struct{})

	// Group services by baseline HTTPRouteRef so shared HTTPRoutes are handled cleanly without collisions.
	routeGroups := make(map[string][]previewv1alpha1.ServiceOverride)
	var routeOrder []string
	for _, svc := range services {
		workloadName := preview.WorkloadNameFor(svc.TargetService)
		bSvc := baselineSvcs[svc.TargetService]
		port := servicePort(bSvc)

		info := RoutingInfo{
			RoutingHeader: routingHeader,
		}
		if bSvc != nil {
			info.PreviewURL = fmt.Sprintf("http://%s.%s.svc:%d", workloadName, ns, port)
		}

		// GAMMA east-west mesh routing targeting the baseline ClusterIP Service.
		if svc.MeshRouting {
			if bSvc == nil {
				return nil, fmt.Errorf("service %q has meshRouting enabled but baseline Service %s/%s was not found",
					svc.TargetService, ns, svc.EffectiveServiceName())
			}
			meshName, err := reconcileMeshRoute(ctx, c, scheme, preview, svc, bSvc, previewHeaderMatch)
			if err != nil {
				return nil, err
			}
			info.MeshRouteName = meshName
			desiredRoutes[meshName] = struct{}{}
		}

		results[svc.TargetService] = info

		ref := effectiveHTTPRouteRef(preview, svc)
		if ref != "" {
			if _, seen := routeGroups[ref]; !seen {
				routeOrder = append(routeOrder, ref)
			}
			routeGroups[ref] = append(routeGroups[ref], svc)
		}
	}
	sort.Strings(routeOrder)

	for _, httpRouteRef := range routeOrder {
		groupSvcs := routeGroups[httpRouteRef]
		baseRoute := &gatewayv1.HTTPRoute{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: httpRouteRef}, baseRoute); err != nil {
			return nil, fmt.Errorf("get baseline HTTPRoute %s/%s: %w", ns, httpRouteRef, err)
		}

		urlScheme := deriveScheme(ctx, c, preview, baseRoute)

		// Map baseline Kubernetes Service name -> preview Service name for every swapped service in this group.
		backendMap := make(map[string]string, len(groupSvcs))
		for _, svc := range groupSvcs {
			bSvcName := svc.EffectiveServiceName()
			if baselineSvcs[svc.TargetService] == nil {
				return nil, fmt.Errorf("service %q references httpRouteRef %q but baseline Service %s/%s was not found",
					svc.TargetService, httpRouteRef, ns, bSvcName)
			}
			backendMap[bSvcName] = preview.WorkloadNameFor(svc.TargetService)
		}

		// 1. Header-based routing (used in header, both, and proxy modes): create a dedicated preview HTTPRoute
		//    with the same parentRefs & hostnames as baseRoute, copying each matching rule (with ALL filters,
		//    paths, methods, query params, and ports) and adding the preview header/baggage match. Never mutates baseRoute!
		if mode == previewv1alpha1.RoutingModeHeader || mode == previewv1alpha1.RoutingModeBoth || mode == previewv1alpha1.RoutingModeProxy {
			hdrRules := buildHeaderRules(baseRoute.Spec.Rules, backendMap, previewHeaderMatch, baselineSvcs, groupSvcs)
			if len(hdrRules) > 0 {
				hdrName := headerRouteName(httpRouteRef, preview.Name)
				labels := previewEnvLabels(preview.Name)
				labels["klados.io/route-type"] = "header"
				labels["klados.io/baseline-route"] = httpRouteRef

				desired := &gatewayv1.HTTPRoute{
					ObjectMeta: metav1.ObjectMeta{
						Name:      hdrName,
						Namespace: ns,
						Labels:    labels,
					},
					Spec: gatewayv1.HTTPRouteSpec{
						CommonRouteSpec: *baseRoute.Spec.CommonRouteSpec.DeepCopy(),
						Hostnames:       append([]gatewayv1.Hostname(nil), baseRoute.Spec.Hostnames...),
						Rules:           hdrRules,
					},
				}
				if err := upsertHTTPRoute(ctx, c, scheme, preview, desired); err != nil {
					return nil, fmt.Errorf("reconcile header HTTPRoute %s: %w", hdrName, err)
				}
				desiredRoutes[hdrName] = struct{}{}
			}
		}

		// 2. Proxy mode (share-ingress): do NOT clone subdomain HTTPRoutes; klados-proxy terminates
		//    <prefix>.<proxyBaseDomain>, injects the preview header/baggage, and forwards through
		//    the real staging Gateway so all external SecurityPolicy/WAF/JWT filters apply automatically.
		if mode == previewv1alpha1.RoutingModeProxy {
			proxyDomain := effectiveProxyBaseDomain(preview)
			if proxyDomain != "" {
				prefix := effectiveUnifiedSubdomainPrefix(preview)
				u := fmt.Sprintf("%s://%s.%s", urlScheme, prefix, proxyDomain)
				for _, svc := range groupSvcs {
					info := results[svc.TargetService]
					info.PreviewURL = u
					results[svc.TargetService] = info
				}
			}
			continue
		}

		// 3. Direct subdomain-based routing: preserve ALL baseline rules (including auth/CORS/rate-limit filters,
		//    deny rules like /api/v1/internal, and unswapped backends) on the preview hostname(s).
		hasBaseDomain := preview.Spec.Routing != nil && preview.Spec.Routing.BaseDomain != ""
		unified := isUnifiedSubdomain(preview, groupSvcs)

		if (mode == previewv1alpha1.RoutingModeSubdomain || mode == previewv1alpha1.RoutingModeBoth) && hasBaseDomain {
			if unified {
				prefix := effectiveUnifiedSubdomainPrefix(preview)
				subName := unifiedSubdomainRouteName(httpRouteRef, preview.Name)
				hostname := gatewayv1.Hostname(fmt.Sprintf("%s.%s", prefix, preview.Spec.Routing.BaseDomain))
				subRules := buildSubdomainRules(baseRoute.Spec.Rules, backendMap, baselineSvcs, groupSvcs)

				labels := previewEnvLabels(preview.Name)
				labels["klados.io/route-type"] = "subdomain"
				labels["klados.io/baseline-route"] = httpRouteRef

				desired := &gatewayv1.HTTPRoute{
					ObjectMeta: metav1.ObjectMeta{
						Name:      subName,
						Namespace: ns,
						Labels:    labels,
					},
					Spec: gatewayv1.HTTPRouteSpec{
						CommonRouteSpec: *baseRoute.Spec.CommonRouteSpec.DeepCopy(),
						Hostnames:       []gatewayv1.Hostname{hostname},
						Rules:           subRules,
					},
				}
				if err := upsertHTTPRoute(ctx, c, scheme, preview, desired); err != nil {
					return nil, fmt.Errorf("reconcile unified subdomain HTTPRoute %s: %w", subName, err)
				}
				desiredRoutes[subName] = struct{}{}

				u := fmt.Sprintf("%s://%s.%s", urlScheme, prefix, preview.Spec.Routing.BaseDomain)
				for _, svc := range groupSvcs {
					info := results[svc.TargetService]
					info.PreviewURL = u
					results[svc.TargetService] = info
				}
			} else {
				for _, svc := range groupSvcs {
					prefix := effectiveSubdomainPrefix(preview, svc, multiService)
					subName := serviceSubdomainRouteName(httpRouteRef, svc.TargetService, preview.Name)
					hostname := gatewayv1.Hostname(fmt.Sprintf("%s.%s", prefix, preview.Spec.Routing.BaseDomain))
					singleMap := map[string]string{
						svc.EffectiveServiceName(): preview.WorkloadNameFor(svc.TargetService),
					}
					subRules := buildSubdomainRules(baseRoute.Spec.Rules, singleMap, baselineSvcs, []previewv1alpha1.ServiceOverride{svc})

					labels := previewManagedLabels(preview.Name, svc.TargetService)
					labels["klados.io/route-type"] = "subdomain"
					labels["klados.io/baseline-route"] = httpRouteRef

					desired := &gatewayv1.HTTPRoute{
						ObjectMeta: metav1.ObjectMeta{
							Name:      subName,
							Namespace: ns,
							Labels:    labels,
						},
						Spec: gatewayv1.HTTPRouteSpec{
							CommonRouteSpec: *baseRoute.Spec.CommonRouteSpec.DeepCopy(),
							Hostnames:       []gatewayv1.Hostname{hostname},
							Rules:           subRules,
						},
					}
					if err := upsertHTTPRoute(ctx, c, scheme, preview, desired); err != nil {
						return nil, fmt.Errorf("reconcile subdomain HTTPRoute %s: %w", subName, err)
					}
					desiredRoutes[subName] = struct{}{}

					info := results[svc.TargetService]
					info.PreviewURL = fmt.Sprintf("%s://%s.%s", urlScheme, prefix, preview.Spec.Routing.BaseDomain)
					results[svc.TargetService] = info
				}
			}
		} else if hasBaseDomain {
			// Header-only mode with BaseDomain: report base URL using derived scheme.
			u := fmt.Sprintf("%s://%s", urlScheme, preview.Spec.Routing.BaseDomain)
			for _, svc := range groupSvcs {
				info := results[svc.TargetService]
				info.PreviewURL = u
				results[svc.TargetService] = info
			}
		}
	}

	// Mount any ExtraHTTPRouteRefs onto the preview subdomain hostname so unswapped services
	// (e.g. staging core's /api route on a web-only preview subdomain) remain reachable (R8).
	if (mode == previewv1alpha1.RoutingModeSubdomain || mode == previewv1alpha1.RoutingModeBoth) &&
		preview.Spec.Routing != nil && preview.Spec.Routing.BaseDomain != "" && len(preview.Spec.Routing.ExtraHTTPRouteRefs) > 0 {
		prefix := effectiveUnifiedSubdomainPrefix(preview)
		hostname := gatewayv1.Hostname(fmt.Sprintf("%s.%s", prefix, preview.Spec.Routing.BaseDomain))
		for _, extraRef := range preview.Spec.Routing.ExtraHTTPRouteRefs {
			if extraRef == "" {
				continue
			}
			if _, alreadyHandled := routeGroups[extraRef]; alreadyHandled {
				continue
			}
			extraBase := &gatewayv1.HTTPRoute{}
			if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: extraRef}, extraBase); err != nil {
				return nil, fmt.Errorf("get extra baseline HTTPRoute %s/%s: %w", ns, extraRef, err)
			}
			subName := unifiedSubdomainRouteName(extraRef, preview.Name)
			labels := previewEnvLabels(preview.Name)
			labels["klados.io/route-type"] = "subdomain"
			labels["klados.io/baseline-route"] = extraRef
			desired := &gatewayv1.HTTPRoute{
				ObjectMeta: metav1.ObjectMeta{
					Name:      subName,
					Namespace: ns,
					Labels:    labels,
				},
				Spec: gatewayv1.HTTPRouteSpec{
					CommonRouteSpec: *extraBase.Spec.CommonRouteSpec.DeepCopy(),
					Hostnames:       []gatewayv1.Hostname{hostname},
					Rules:           buildSubdomainRules(extraBase.Spec.Rules, nil, nil, nil),
				},
			}
			if err := upsertHTTPRoute(ctx, c, scheme, preview, desired); err != nil {
				return nil, fmt.Errorf("reconcile extra subdomain HTTPRoute %s: %w", subName, err)
			}
			desiredRoutes[subName] = struct{}{}
		}
	}

	// Clean up stale preview HTTPRoutes (e.g. removed services or changed routing mode).
	if err := cleanupStaleRoutes(ctx, c, ns, preview.Name, desiredRoutes); err != nil {
		return nil, err
	}

	return results, nil
}

// buildHeaderRules clones every baseline rule that targets a swapped service, preserving all
// baseline Matches (paths, methods, queryParams, headers), Filters, Timeouts, and BackendRef ports,
// and appending the preview header/baggage match to every Match entry.
func buildHeaderRules(
	baseRules []gatewayv1.HTTPRouteRule,
	backendMap map[string]string,
	previewHeader gatewayv1.HTTPHeaderMatch,
	baselineSvcs map[string]*corev1.Service,
	groupSvcs []previewv1alpha1.ServiceOverride,
) []gatewayv1.HTTPRouteRule {

	var out []gatewayv1.HTTPRouteRule
	for _, rule := range baseRules {
		cloned := rule.DeepCopy()
		matched := rewriteRuleBackends(cloned, backendMap)
		if !matched {
			continue
		}
		if len(cloned.Matches) == 0 {
			cloned.Matches = []gatewayv1.HTTPRouteMatch{
				{Headers: []gatewayv1.HTTPHeaderMatch{previewHeader}},
			}
		} else {
			for i := range cloned.Matches {
				cloned.Matches[i].Headers = upsertHeaderMatch(cloned.Matches[i].Headers, previewHeader)
			}
		}
		out = append(out, *cloned)
	}

	// Fallback if baseline route had no rules referencing any swapped backend explicitly
	// (for example, a route with empty rules in a test fixture): emit a single rule per swapped service.
	if len(out) == 0 && len(baseRules) == 0 {
		for _, svc := range groupSvcs {
			port := servicePort(baselineSvcs[svc.TargetService])
			out = append(out, gatewayv1.HTTPRouteRule{
				Matches: []gatewayv1.HTTPRouteMatch{
					{Headers: []gatewayv1.HTTPHeaderMatch{previewHeader}},
				},
				BackendRefs: []gatewayv1.HTTPBackendRef{
					{
						BackendRef: gatewayv1.BackendRef{
							BackendObjectReference: gatewayv1.BackendObjectReference{
								Name: gatewayv1.ObjectName(backendMap[svc.EffectiveServiceName()]),
								Port: &port,
							},
						},
					},
				},
			})
		}
	}

	return out
}

// buildSubdomainRules clones ALL baseline rules (preserving every path, filter, deny rule,
// and unswapped backend) and replaces only BackendRefs targeting swapped services.
func buildSubdomainRules(
	baseRules []gatewayv1.HTTPRouteRule,
	backendMap map[string]string,
	baselineSvcs map[string]*corev1.Service,
	groupSvcs []previewv1alpha1.ServiceOverride,
) []gatewayv1.HTTPRouteRule {
	if len(baseRules) == 0 {
		var out []gatewayv1.HTTPRouteRule
		for _, svc := range groupSvcs {
			port := servicePort(baselineSvcs[svc.TargetService])
			out = append(out, gatewayv1.HTTPRouteRule{
				BackendRefs: []gatewayv1.HTTPBackendRef{
					{
						BackendRef: gatewayv1.BackendRef{
							BackendObjectReference: gatewayv1.BackendObjectReference{
								Name: gatewayv1.ObjectName(backendMap[svc.EffectiveServiceName()]),
								Port: &port,
							},
						},
					},
				},
			})
		}
		return out
	}

	out := make([]gatewayv1.HTTPRouteRule, 0, len(baseRules))
	for _, rule := range baseRules {
		cloned := rule.DeepCopy()
		rewriteRuleBackends(cloned, backendMap)
		out = append(out, *cloned)
	}
	return out
}

// rewriteRuleBackends rewrites any BackendRef matching a key in backendMap to the preview Service name,
// preserving Port, Weight, Filters, Group, Kind, and Namespace. Returns true if any backend matched.
func rewriteRuleBackends(rule *gatewayv1.HTTPRouteRule, backendMap map[string]string) bool {
	matched := false
	for i := range rule.BackendRefs {
		ref := &rule.BackendRefs[i]
		// Only rewrite Service backends (empty Kind or "Service").
		if ref.Kind != nil && *ref.Kind != "" && *ref.Kind != "Service" {
			continue
		}
		if previewName, ok := backendMap[string(ref.Name)]; ok {
			ref.Name = gatewayv1.ObjectName(previewName)
			matched = true
		}
	}
	return matched
}

func upsertHeaderMatch(headers []gatewayv1.HTTPHeaderMatch, target gatewayv1.HTTPHeaderMatch) []gatewayv1.HTTPHeaderMatch {
	for i := range headers {
		if strings.EqualFold(string(headers[i].Name), string(target.Name)) {
			headers[i] = target
			return headers
		}
	}
	return append(headers, target)
}

func upsertHTTPRoute(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	desired *gatewayv1.HTTPRoute,
) error {
	setOwnerRefIfSameNamespace(preview, desired, scheme)

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &gatewayv1.HTTPRoute{}
		err := c.Get(ctx, types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, existing)
		if apierrors.IsNotFound(err) {
			return c.Create(ctx, desired.DeepCopy())
		}
		if err != nil {
			return err
		}
		if ownerErr := assertOwnedByPreview("HTTPRoute", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existing.Labels = desired.Labels
		existing.Spec = desired.Spec
		setOwnerRefIfSameNamespace(preview, existing, scheme)
		return c.Update(ctx, existing)
	})
}

// reconcileMeshRoute creates or updates a GAMMA east-west HTTPRoute whose parentRef targets
// the baseline ClusterIP Service, routing traffic matching the preview header or W3C baggage
// to the preview Service and falling back to the baseline Service.
func reconcileMeshRoute(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineSvc *corev1.Service,
	previewHeader gatewayv1.HTTPHeaderMatch,
) (string, error) {
	ns := preview.Spec.BaseNamespace
	name := meshRouteName(svc.TargetService, preview.Name)
	workloadName := preview.WorkloadNameFor(svc.TargetService)
	baselineSvcName := svc.EffectiveServiceName()

	coreGroup := gatewayv1.Group("")
	serviceKind := gatewayv1.Kind("Service")
	labels := previewManagedLabels(preview.Name, svc.TargetService)
	labels["klados.io/route-type"] = "gamma-mesh"

	port := servicePort(baselineSvc)
	parentRefs := []gatewayv1.ParentReference{
		{
			Group: &coreGroup,
			Kind:  &serviceKind,
			Name:  gatewayv1.ObjectName(baselineSvcName),
			Port:  &port,
		},
	}

	desired := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    labels,
		},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{
				ParentRefs: parentRefs,
			},
			Rules: []gatewayv1.HTTPRouteRule{
				{
					Matches: []gatewayv1.HTTPRouteMatch{
						{
							Headers: []gatewayv1.HTTPHeaderMatch{previewHeader},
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
									Name: gatewayv1.ObjectName(baselineSvcName),
									Port: &port,
								},
							},
						},
					},
				},
			},
		},
	}

	if err := upsertHTTPRoute(ctx, c, scheme, preview, desired); err != nil {
		return "", fmt.Errorf("reconcile GAMMA mesh HTTPRoute %s: %w", name, err)
	}
	return name, nil
}

func cleanupStaleRoutes(ctx context.Context, c client.Client, ns, previewName string, desired map[string]struct{}) error {
	routes := &gatewayv1.HTTPRouteList{}
	if err := c.List(ctx, routes, client.InNamespace(ns), client.MatchingLabels(previewEnvLabels(previewName))); err != nil {
		return fmt.Errorf("list preview HTTPRoutes: %w", err)
	}
	for i := range routes.Items {
		r := &routes.Items[i]
		if _, keep := desired[r.Name]; keep {
			continue
		}
		if err := c.Delete(ctx, r); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale HTTPRoute %s: %w", r.Name, err)
		}
	}
	return nil
}

// cleanupRouting deletes ONLY Klados-managed HTTPRoutes labeled for this preview environment.
// It never modifies or strips rules from baseline staging HTTPRoutes (R11).
func cleanupRouting(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace

	routes := &gatewayv1.HTTPRouteList{}
	if err := c.List(ctx, routes, client.InNamespace(ns), client.MatchingLabels(previewEnvLabels(preview.Name))); err != nil {
		return fmt.Errorf("list preview HTTPRoutes: %w", err)
	}
	for i := range routes.Items {
		if delErr := c.Delete(ctx, &routes.Items[i]); delErr != nil && !apierrors.IsNotFound(delErr) {
			return fmt.Errorf("delete preview HTTPRoute %s: %w", routes.Items[i].Name, delErr)
		}
	}

	return nil
}
