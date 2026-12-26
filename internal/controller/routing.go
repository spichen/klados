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

var invalidRouteNameChars = regexp.MustCompile(`[^a-z0-9.-]+`)

func safeRouteName(parts ...string) string {
	raw := strings.ToLower(strings.Join(parts, "-"))
	name := strings.Trim(invalidRouteNameChars.ReplaceAllString(raw, "-"), "-.")
	if name == "" {
		name = "route"
	}
	if len(name) <= 253 {
		return name
	}
	h := sha256.Sum256([]byte(raw))
	suffix := hex.EncodeToString(h[:4])
	return strings.TrimRight(name[:244], "-.") + "-" + suffix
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
		// Full-string RE2 pattern compatible with Envoy/Cilium safe_regex as well as partial matchers:
		// matches key=val anywhere inside a comma-separated W3C baggage header without matching substrings.
		pattern := fmt.Sprintf(`(?:^|.*,)\s*%s=%s(?:\s*[;,].*|$)`, regexp.QuoteMeta(key), regexp.QuoteMeta(val))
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

	// Index any HTTPRouteOverrides supplied via PR manifest diffs.
	routeOverrides := make(map[string]previewv1alpha1.HTTPRouteOverride)
	if preview.Spec.Routing != nil {
		for _, ov := range preview.Spec.Routing.HTTPRouteOverrides {
			if ov.Name != "" {
				routeOverrides[ov.Name] = ov
			}
		}
	}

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

		// GAMMA east-west mesh routing targeting the baseline ClusterIP Service (all ports).
		if svc.MeshRouting {
			if bSvc == nil {
				return nil, fmt.Errorf("service %q has meshRouting enabled but baseline Service %s/%s was not found",
					svc.TargetService, ns, svc.EffectiveServiceName())
			}
			meshNames, err := reconcileMeshRoutes(ctx, c, scheme, preview, svc, bSvc, previewHeaderMatch)
			if err != nil {
				return nil, err
			}
			if len(meshNames) > 0 {
				info.MeshRouteName = meshNames[0]
				for _, mn := range meshNames {
					desiredRoutes[mn] = struct{}{}
				}
			}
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
	// Ensure any HTTPRouteOverride is reconciled even if no service explicitly set httpRouteRef.
	for ovName := range routeOverrides {
		if _, seen := routeGroups[ovName]; !seen {
			routeOrder = append(routeOrder, ovName)
			routeGroups[ovName] = nil
		}
	}
	sort.Strings(routeOrder)

	for _, httpRouteRef := range routeOrder {
		groupSvcs := routeGroups[httpRouteRef]
		ov, hasOverride := routeOverrides[httpRouteRef]

		baseRoute := &gatewayv1.HTTPRoute{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: httpRouteRef}, baseRoute)
		if getErr != nil {
			if apierrors.IsNotFound(getErr) && hasOverride && ov.CreateIfMissing {
				baseRoute = &gatewayv1.HTTPRoute{
					ObjectMeta: metav1.ObjectMeta{
						Name:      httpRouteRef,
						Namespace: ns,
					},
					Spec: gatewayv1.HTTPRouteSpec{
						CommonRouteSpec: gatewayv1.CommonRouteSpec{
							ParentRefs: append([]gatewayv1.ParentReference(nil), ov.ParentRefs...),
						},
						Hostnames: append([]gatewayv1.Hostname(nil), ov.Hostnames...),
						Rules:     append([]gatewayv1.HTTPRouteRule(nil), ov.Rules...),
					},
				}
			} else {
				return nil, fmt.Errorf("get baseline HTTPRoute %s/%s: %w", ns, httpRouteRef, getErr)
			}
		} else if hasOverride {
			// Overlay PR manifest HTTPRoute changes in-memory without mutating the cluster's baseline HTTPRoute.
			baseRoute = baseRoute.DeepCopy()
			if len(ov.Rules) > 0 {
				baseRoute.Spec.Rules = append([]gatewayv1.HTTPRouteRule(nil), ov.Rules...)
			}
			if len(ov.Hostnames) > 0 {
				baseRoute.Spec.Hostnames = append([]gatewayv1.Hostname(nil), ov.Hostnames...)
			}
			if len(ov.ParentRefs) > 0 {
				baseRoute.Spec.ParentRefs = append([]gatewayv1.ParentReference(nil), ov.ParentRefs...)
			}
		}

		urlScheme := deriveScheme(ctx, c, preview, baseRoute)

		// Map baseline Kubernetes Service name -> preview Service name for every swapped service in this group.
		// When an HTTPRouteOverride is present, also include any other swapped/PR-created service referenced by its rules.
		backendMap := make(map[string]string, len(groupSvcs))
		urlUpdateSvcs := append([]previewv1alpha1.ServiceOverride(nil), groupSvcs...)
		seenUpdateSvc := make(map[string]struct{}, len(groupSvcs))
		for _, svc := range groupSvcs {
			bSvcName := svc.EffectiveServiceName()
			if baselineSvcs[svc.TargetService] == nil {
				return nil, fmt.Errorf("service %q references httpRouteRef %q but baseline Service %s/%s was not found",
					svc.TargetService, httpRouteRef, ns, bSvcName)
			}
			backendMap[bSvcName] = preview.WorkloadNameFor(svc.TargetService)
			seenUpdateSvc[svc.TargetService] = struct{}{}
		}
		if hasOverride {
			referencedBackends := collectRuleBackendServiceNames(baseRoute.Spec.Rules, ns)
			for _, svc := range services {
				bSvcName := svc.EffectiveServiceName()
				if baselineSvcs[svc.TargetService] == nil {
					continue
				}
				if _, ok := backendMap[bSvcName]; !ok {
					if _, referenced := referencedBackends[bSvcName]; referenced {
						backendMap[bSvcName] = preview.WorkloadNameFor(svc.TargetService)
						if _, seen := seenUpdateSvc[svc.TargetService]; !seen {
							urlUpdateSvcs = append(urlUpdateSvcs, svc)
							seenUpdateSvc[svc.TargetService] = struct{}{}
						}
					}
				}
			}
		}

		// 1. Header-based routing (used in header, both, and proxy modes): create a dedicated preview HTTPRoute
		//    with the same parentRefs & hostnames as baseRoute, copying each matching rule (with ALL filters,
		//    paths, methods, query params, and ports) and adding the preview header/baggage match. Never mutates baseRoute!
		if mode == previewv1alpha1.RoutingModeHeader || mode == previewv1alpha1.RoutingModeBoth || mode == previewv1alpha1.RoutingModeProxy {
			hdrRules := buildHeaderRules(baseRoute.Spec.Rules, ns, backendMap, previewHeaderMatch, baselineSvcs, urlUpdateSvcs)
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
				for _, svc := range urlUpdateSvcs {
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
		unified := isUnifiedSubdomain(preview, urlUpdateSvcs)

		if (mode == previewv1alpha1.RoutingModeSubdomain || mode == previewv1alpha1.RoutingModeBoth) && hasBaseDomain {
			if unified {
				prefix := effectiveUnifiedSubdomainPrefix(preview)
				subName := unifiedSubdomainRouteName(httpRouteRef, preview.Name)
				hostname := gatewayv1.Hostname(fmt.Sprintf("%s.%s", prefix, preview.Spec.Routing.BaseDomain))
				subRules := buildSubdomainRules(baseRoute.Spec.Rules, ns, backendMap, baselineSvcs, urlUpdateSvcs)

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
				for _, svc := range urlUpdateSvcs {
					info := results[svc.TargetService]
					info.PreviewURL = u
					results[svc.TargetService] = info
				}
			} else {
				for _, svc := range urlUpdateSvcs {
					prefix := effectiveSubdomainPrefix(preview, svc, multiService)
					subName := serviceSubdomainRouteName(httpRouteRef, svc.TargetService, preview.Name)
					hostname := gatewayv1.Hostname(fmt.Sprintf("%s.%s", prefix, preview.Spec.Routing.BaseDomain))
					singleMap := map[string]string{
						svc.EffectiveServiceName(): preview.WorkloadNameFor(svc.TargetService),
					}
					subRules := buildSubdomainRules(baseRoute.Spec.Rules, ns, singleMap, baselineSvcs, []previewv1alpha1.ServiceOverride{svc})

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
			for _, svc := range urlUpdateSvcs {
				info := results[svc.TargetService]
				info.PreviewURL = u
				results[svc.TargetService] = info
			}
		}
	}

	// Mount any ExtraHTTPRouteRefs onto the preview subdomain hostname so unswapped services
	// (e.g. staging core's /api route on a web-only preview subdomain) remain reachable.
	if (mode == previewv1alpha1.RoutingModeSubdomain || mode == previewv1alpha1.RoutingModeBoth) &&
		preview.Spec.Routing != nil && preview.Spec.Routing.BaseDomain != "" && len(preview.Spec.Routing.ExtraHTTPRouteRefs) > 0 {
		prefix := effectiveUnifiedSubdomainPrefix(preview)
		if len(services) == 1 && services[0].SubdomainPrefix != "" &&
			(preview.Spec.Routing.UnifiedSubdomain == nil || !*preview.Spec.Routing.UnifiedSubdomain) {
			prefix = services[0].SubdomainPrefix
		}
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
					Rules:           buildSubdomainRules(extraBase.Spec.Rules, ns, nil, nil, nil),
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
	baseNamespace string,
	backendMap map[string]string,
	previewHeader gatewayv1.HTTPHeaderMatch,
	baselineSvcs map[string]*corev1.Service,
	groupSvcs []previewv1alpha1.ServiceOverride,
) []gatewayv1.HTTPRouteRule {

	var out []gatewayv1.HTTPRouteRule
	for _, rule := range baseRules {
		cloned := rule.DeepCopy()
		matched := rewriteRuleBackends(cloned, baseNamespace, backendMap)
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
	baseNamespace string,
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
		rewriteRuleBackends(cloned, baseNamespace, backendMap)
		out = append(out, *cloned)
	}
	return out
}

func collectRuleBackendServiceNames(rules []gatewayv1.HTTPRouteRule, baseNamespace string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, rule := range rules {
		for _, ref := range rule.BackendRefs {
			if ref.Kind != nil && *ref.Kind != "" && *ref.Kind != "Service" {
				continue
			}
			if ref.Namespace != nil && string(*ref.Namespace) != "" && string(*ref.Namespace) != baseNamespace {
				continue
			}
			out[string(ref.Name)] = struct{}{}
		}
	}
	return out
}

// rewriteRuleBackends rewrites any same-namespace Service BackendRef matching a key in backendMap
// to the preview Service name, preserving Port, Weight, Filters, Group, Kind, and Namespace.
// Cross-namespace BackendRefs are left untouched so traffic to foreign namespaces is never corrupted.
func rewriteRuleBackends(rule *gatewayv1.HTTPRouteRule, baseNamespace string, backendMap map[string]string) bool {
	matched := false
	for i := range rule.BackendRefs {
		ref := &rule.BackendRefs[i]
		// Only rewrite Service backends (empty Kind or "Service").
		if ref.Kind != nil && *ref.Kind != "" && *ref.Kind != "Service" {
			continue
		}
		// Never rewrite BackendRefs targeting a different namespace.
		if ref.Namespace != nil && string(*ref.Namespace) != "" && string(*ref.Namespace) != baseNamespace {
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

// reconcileMeshRoutes creates or updates GAMMA east-west HTTPRoutes targeting every unique port
// on the baseline ClusterIP Service. The primary port uses "<target>-mesh-<preview>"; additional
// ports on multi-port Services get dedicated "<target>-mesh-p<port>-<preview>" routes so traffic
// on each port routes to the matching preview Service port.
func reconcileMeshRoutes(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	baselineSvc *corev1.Service,
	previewHeader gatewayv1.HTTPHeaderMatch,
) ([]string, error) {
	ports := []gatewayv1.PortNumber{servicePort(baselineSvc)}
	if baselineSvc != nil && len(baselineSvc.Spec.Ports) > 1 {
		seen := map[int32]struct{}{int32(ports[0]): {}}
		for _, sp := range baselineSvc.Spec.Ports[1:] {
			if _, ok := seen[sp.Port]; !ok {
				seen[sp.Port] = struct{}{}
				ports = append(ports, gatewayv1.PortNumber(sp.Port))
			}
		}
	}

	names := make([]string, 0, len(ports))
	for i, p := range ports {
		routeName := meshRouteName(svc.TargetService, preview.Name)
		if i > 0 {
			routeName = safeRouteName(svc.TargetService, "mesh", fmt.Sprintf("p%d", p), preview.Name)
		}
		if err := reconcileMeshRouteForPort(ctx, c, scheme, preview, svc, routeName, p, previewHeader); err != nil {
			return nil, err
		}
		names = append(names, routeName)
	}
	return names, nil
}

func reconcileMeshRouteForPort(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	preview *previewv1alpha1.PreviewEnvironment,
	svc previewv1alpha1.ServiceOverride,
	name string,
	port gatewayv1.PortNumber,
	previewHeader gatewayv1.HTTPHeaderMatch,
) error {
	ns := preview.Spec.BaseNamespace
	workloadName := preview.WorkloadNameFor(svc.TargetService)
	baselineSvcName := svc.EffectiveServiceName()

	coreGroup := gatewayv1.Group("")
	serviceKind := gatewayv1.Kind("Service")
	labels := previewManagedLabels(preview.Name, svc.TargetService)
	labels["klados.io/route-type"] = "gamma-mesh"

	portVal := port
	parentRefs := []gatewayv1.ParentReference{
		{
			Group: &coreGroup,
			Kind:  &serviceKind,
			Name:  gatewayv1.ObjectName(baselineSvcName),
			Port:  &portVal,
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
									Port: &portVal,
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
									Port: &portVal,
								},
							},
						},
					},
				},
			},
		},
	}

	if err := upsertHTTPRoute(ctx, c, scheme, preview, desired); err != nil {
		return fmt.Errorf("reconcile GAMMA mesh HTTPRoute %s: %w", name, err)
	}
	return nil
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
