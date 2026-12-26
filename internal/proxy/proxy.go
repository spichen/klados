package proxy

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
)

const (
	AnnotationLastActiveAt = "klados.io/last-active-at"
	maxLastTouchedEntries  = 1024
)

var errAmbiguousSubdomain = errors.New("ambiguous preview subdomain across multiple namespaces")

// Config configures the klados-proxy share-ingress reverse proxy.
type Config struct {
	// ProxyBaseDomain is the wildcard base domain handled by klados-proxy (e.g. "preview.staging.example.com").
	ProxyBaseDomain string

	// UpstreamURL is the real staging Gateway URL (e.g. "http://cilium-gateway-staging.staging.svc").
	UpstreamURL string

	// UpstreamHost is the Host header sent to the real staging Gateway (e.g. "staging.example.com").
	// Defaults to UpstreamURL's host if empty.
	UpstreamHost string

	// Namespace optionally restricts PreviewEnvironment lookup to one namespace (empty = all namespaces).
	Namespace string

	// WakeTimeout is the maximum time to hold a request while waking a sleeping preview. Defaults to 60s.
	WakeTimeout time.Duration

	// WakePollInterval is how often to poll PreviewEnvironment readiness during wake-up. Defaults to 1s.
	WakePollInterval time.Duration

	// ActivityTouchInterval throttles klados.io/last-active-at annotation updates per preview. Defaults to 1m.
	ActivityTouchInterval time.Duration

	// AuthBearerToken requires "Authorization: Bearer <token>" on all proxied requests when non-empty.
	AuthBearerToken string

	// AuthBasic requires HTTP Basic Auth matching "username:password" on all proxied requests when non-empty.
	AuthBasic string

	// AuthForwardURL forwards request credentials (Cookie/Authorization/X-Forwarded-*) to an external
	// auth service (e.g. oauth2-proxy /oauth2/auth); only 2xx responses are allowed through.
	AuthForwardURL string

	// AuthClient optionally overrides the HTTP client used for AuthForwardURL checks.
	AuthClient *http.Client

	// Transport optionally overrides the ReverseProxy HTTP RoundTripper.
	Transport http.RoundTripper

	// Now optionally overrides time.Now for testing.
	Now func() time.Time
}

// Handler is an http.Handler that terminates <preview>.<ProxyBaseDomain>, injects the preview's
// routing header or W3C baggage member, wakes sleeping previews on demand, and proxies through
// the real staging Gateway so all external SecurityPolicy/WAF/JWT filters apply automatically.
type Handler struct {
	Client   client.Client
	Cfg      Config
	upstream *url.URL
	proxy    *httputil.ReverseProxy

	mu          sync.Mutex
	lastTouched map[string]time.Time
}

// NewHandler constructs a validated klados-proxy Handler.
func NewHandler(c client.Client, cfg Config) (*Handler, error) {
	if cfg.ProxyBaseDomain == "" {
		return nil, fmt.Errorf("ProxyBaseDomain is required")
	}
	if cfg.UpstreamURL == "" {
		return nil, fmt.Errorf("UpstreamURL is required")
	}
	u, err := url.Parse(cfg.UpstreamURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid UpstreamURL %q", cfg.UpstreamURL)
	}
	if cfg.WakeTimeout <= 0 {
		cfg.WakeTimeout = 60 * time.Second
	}
	if cfg.WakePollInterval <= 0 {
		cfg.WakePollInterval = 1 * time.Second
	}
	if cfg.ActivityTouchInterval <= 0 {
		cfg.ActivityTouchInterval = time.Minute
	}
	cfg.ProxyBaseDomain = strings.ToLower(strings.TrimPrefix(cfg.ProxyBaseDomain, "."))

	if cfg.AuthBasic != "" && !strings.Contains(cfg.AuthBasic, ":") {
		return nil, fmt.Errorf("invalid AuthBasic format: expected username:password")
	}
	if cfg.AuthForwardURL != "" {
		au, parseErr := url.Parse(cfg.AuthForwardURL)
		if parseErr != nil || au.Scheme == "" || au.Host == "" {
			return nil, fmt.Errorf("invalid AuthForwardURL %q", cfg.AuthForwardURL)
		}
	}
	if cfg.AuthClient == nil {
		cfg.AuthClient = &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	h := &Handler{
		Client:      c,
		Cfg:         cfg,
		upstream:    u,
		lastTouched: map[string]time.Time{},
	}

	targetHost := cfg.UpstreamHost
	if targetHost == "" {
		targetHost = u.Host
	}
	rp := &httputil.ReverseProxy{
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(u)
			pr.SetXForwarded()
			pr.Out.Host = targetHost
			pr.Out.Header.Set("X-Forwarded-Host", pr.In.Host)
		},
	}
	if cfg.Transport != nil {
		rp.Transport = cfg.Transport
	}
	h.proxy = rp
	return h, nil
}

func (h *Handler) now() time.Time {
	if h.Cfg.Now != nil {
		return h.Cfg.Now()
	}
	return time.Now().UTC()
}

// ServeHTTP handles health probes and preview subdomain proxying.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	}

	// Authenticate before preview lookup/wake-up so unauthenticated callers cannot enumerate or wake previews.
	if !h.authenticate(w, r) {
		return
	}

	subdomain, ok := extractSubdomain(r.Host, h.Cfg.ProxyBaseDomain)
	if !ok {
		http.Error(w, fmt.Sprintf("host %q does not match preview domain *.%s", r.Host, h.Cfg.ProxyBaseDomain), http.StatusNotFound)
		return
	}

	preview, err := h.findPreview(r.Context(), subdomain)
	if err != nil {
		if errors.Is(err, errAmbiguousSubdomain) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		http.Error(w, fmt.Sprintf("lookup preview: %v", err), http.StatusBadGateway)
		return
	}
	if preview == nil {
		http.Error(w, fmt.Sprintf("preview environment %q not found", subdomain), http.StatusNotFound)
		return
	}

	// Touch last-active-at (and wake if sleeping). Also hold concurrent requests while an
	// idle-sleep-enabled preview is mid-wake in Provisioning so they don't hit 0 ready endpoints.
	needsWake := preview.Status.Sleeping || preview.Status.Phase == previewv1alpha1.PhaseSleeping
	needsWait := needsWake || (preview.Spec.IdleSleepAfter != "" && preview.Status.Phase == previewv1alpha1.PhaseProvisioning)
	if err := h.touchActivity(r.Context(), preview, needsWake); err != nil && needsWake {
		http.Error(w, fmt.Sprintf("failed to wake sleeping preview %q: %v", preview.Name, err), http.StatusServiceUnavailable)
		return
	}

	if needsWait {
		if err := h.waitUntilReady(r.Context(), types.NamespacedName{Namespace: preview.Namespace, Name: preview.Name}); err != nil {
			http.Error(w, fmt.Sprintf("preview %q is waking up; timed out waiting for Ready: %v", preview.Name, err), http.StatusServiceUnavailable)
			return
		}
	}

	// Clone request headers before mutating so we never mutate the caller's original map in place.
	outReq := r.Clone(r.Context())
	// Strip proxy-consumed Authorization credentials so proxy secrets are never leaked upstream.
	if h.Cfg.AuthBearerToken != "" || h.Cfg.AuthBasic != "" {
		outReq.Header.Del("Authorization")
	}
	// Inject the preview routing header or append W3C baggage member (preserving existing baggage).
	injectRoutingHeader(outReq.Header, preview)
	h.proxy.ServeHTTP(w, outReq)
}

func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) bool {
	if h.Cfg.AuthBearerToken != "" {
		authz := r.Header.Get("Authorization")
		const prefix = "Bearer "
		if !strings.HasPrefix(authz, prefix) ||
			subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(authz, prefix)), []byte(h.Cfg.AuthBearerToken)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="klados-proxy"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return false
		}
	}

	if h.Cfg.AuthBasic != "" {
		expectedUser, expectedPass, _ := strings.Cut(h.Cfg.AuthBasic, ":")
		user, pass, ok := r.BasicAuth()
		if !ok ||
			subtle.ConstantTimeCompare([]byte(user), []byte(expectedUser)) != 1 ||
			subtle.ConstantTimeCompare([]byte(pass), []byte(expectedPass)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="klados-proxy"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return false
		}
	}

	if h.Cfg.AuthForwardURL != "" {
		authReq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, h.Cfg.AuthForwardURL, nil)
		if err != nil {
			http.Error(w, "auth check misconfigured", http.StatusBadGateway)
			return false
		}
		if cookies := r.Header.Values("Cookie"); len(cookies) > 0 {
			authReq.Header.Set("Cookie", strings.Join(cookies, "; "))
		}
		if authz := r.Header.Get("Authorization"); authz != "" {
			authReq.Header.Set("Authorization", authz)
		}
		proto := "http"
		if r.TLS != nil {
			proto = "https"
		}
		authReq.Header.Set("X-Forwarded-Method", r.Method)
		authReq.Header.Set("X-Forwarded-Proto", proto)
		authReq.Header.Set("X-Forwarded-Host", r.Host)
		authReq.Header.Set("X-Forwarded-Uri", r.URL.RequestURI())

		resp, err := h.Cfg.AuthClient.Do(authReq)
		if err != nil {
			http.Error(w, fmt.Sprintf("auth forward request failed: %v", err), http.StatusBadGateway)
			return false
		}
		defer func() {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
			_ = resp.Body.Close()
		}()

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			for _, hdrName := range []string{"Location", "WWW-Authenticate", "Set-Cookie"} {
				for _, v := range resp.Header.Values(hdrName) {
					w.Header().Add(hdrName, v)
				}
			}
			status := resp.StatusCode
			if status != http.StatusUnauthorized && status != http.StatusForbidden && status != http.StatusFound && status != http.StatusTemporaryRedirect {
				status = http.StatusUnauthorized
			}
			http.Error(w, "unauthorized", status)
			return false
		}
	}

	return true
}

// extractSubdomain extracts the single left-most subdomain label from "<sub >.<baseDomain>[:port]".
func extractSubdomain(hostHeader, baseDomain string) (string, bool) {
	host := strings.ToLower(strings.TrimSpace(hostHeader))
	if idx := strings.LastIndex(host, ":"); idx > 0 {
		host = host[:idx]
	}
	suffix := "." + baseDomain
	if !strings.HasSuffix(host, suffix) {
		return "", false
	}
	sub := strings.TrimSuffix(host, suffix)
	if sub == "" || strings.Contains(sub, ".") {
		return "", false
	}
	return sub, true
}

func (h *Handler) findPreview(ctx context.Context, subdomain string) (*previewv1alpha1.PreviewEnvironment, error) {
	list := &previewv1alpha1.PreviewEnvironmentList{}
	var opts []client.ListOption
	if h.Cfg.Namespace != "" {
		opts = append(opts, client.InNamespace(h.Cfg.Namespace))
	}
	if err := h.Client.List(ctx, list, opts...); err != nil {
		return nil, err
	}
	var matched *previewv1alpha1.PreviewEnvironment
	for i := range list.Items {
		p := &list.Items[i]
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		prefix := p.Name
		if p.Spec.Routing != nil && p.Spec.Routing.SubdomainPrefix != "" {
			prefix = p.Spec.Routing.SubdomainPrefix
		}
		if strings.EqualFold(prefix, subdomain) {
			if matched != nil {
				return nil, fmt.Errorf("%w: %q matches both %s/%s and %s/%s (configure --watch-namespace or unique subdomainPrefix)",
					errAmbiguousSubdomain, subdomain, matched.Namespace, matched.Name, p.Namespace, p.Name)
			}
			matched = p
		}
	}
	return matched, nil
}

func (h *Handler) touchActivity(ctx context.Context, preview *previewv1alpha1.PreviewEnvironment, force bool) error {
	keyStr := preview.Namespace + "/" + preview.Name
	now := h.now()
	if !force {
		h.mu.Lock()
		last := h.lastTouched[keyStr]
		h.mu.Unlock()
		if !last.IsZero() && now.Sub(last) < h.Cfg.ActivityTouchInterval {
			return nil
		}
	}

	nn := types.NamespacedName{Namespace: preview.Namespace, Name: preview.Name}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &previewv1alpha1.PreviewEnvironment{}
		if err := h.Client.Get(ctx, nn, latest); err != nil {
			return err
		}
		base := latest.DeepCopy()
		if latest.Annotations == nil {
			latest.Annotations = map[string]string{}
		}
		latest.Annotations[AnnotationLastActiveAt] = now.UTC().Format(time.RFC3339)
		return h.Client.Patch(ctx, latest, client.MergeFrom(base))
	})
	if err != nil {
		return err
	}

	h.mu.Lock()
	if len(h.lastTouched) >= maxLastTouchedEntries {
		cutoff := now.Add(-2 * h.Cfg.ActivityTouchInterval)
		for k, ts := range h.lastTouched {
			if ts.Before(cutoff) {
				delete(h.lastTouched, k)
			}
		}
		if len(h.lastTouched) >= maxLastTouchedEntries {
			clear(h.lastTouched)
		}
	}
	h.lastTouched[keyStr] = now
	h.mu.Unlock()
	return nil
}

func (h *Handler) waitUntilReady(ctx context.Context, key types.NamespacedName) error {
	waitCtx, cancel := context.WithTimeout(ctx, h.Cfg.WakeTimeout)
	defer cancel()
	ticker := time.NewTicker(h.Cfg.WakePollInterval)
	defer ticker.Stop()

	for {
		latest := &previewv1alpha1.PreviewEnvironment{}
		if err := h.Client.Get(waitCtx, key, latest); err != nil {
			return err
		}
		if latest.Status.Phase == previewv1alpha1.PhaseReady && !latest.Status.Sleeping {
			return nil
		}
		if latest.Status.Phase == previewv1alpha1.PhaseFailed {
			return fmt.Errorf("preview entered Failed phase")
		}
		select {
		case <-waitCtx.Done():
			return waitCtx.Err()
		case <-ticker.C:
		}
	}
}

// injectRoutingHeader strips any spoofed preview routing headers (across both custom-header and
// W3C baggage modes) and injects only the resolved preview's routing token.
func injectRoutingHeader(hdr http.Header, preview *previewv1alpha1.PreviewEnvironment) {
	val := preview.EffectiveHeaderValue()
	existingBaggage := strings.Join(hdr.Values("baggage"), ",")

	// Always strip any client-spoofed default/configured preview header before injecting.
	hdr.Del("x-preview-id")
	hdr.Del(preview.EffectiveHeaderName())

	if preview.EffectiveUseBaggage() {
		baggageKey := preview.EffectiveBaggageKey()
		hdr.Set("baggage", upsertBaggageMember(existingBaggage, baggageKey, val))
		return
	}

	// In custom-header mode, also strip any client-spoofed klados baggage member while keeping other OTel entries.
	if strings.TrimSpace(existingBaggage) != "" {
		cleaned := removeBaggageMember(existingBaggage, preview.EffectiveBaggageKey())
		if cleaned == "" {
			hdr.Del("baggage")
		} else {
			hdr.Set("baggage", cleaned)
		}
	}
	hdr.Set(preview.EffectiveHeaderName(), val)
}

func removeBaggageMember(existing, key string) string {
	parts := strings.Split(existing, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		eq := strings.Index(trimmed, "=")
		if eq > 0 && strings.TrimSpace(trimmed[:eq]) == key {
			continue
		}
		out = append(out, trimmed)
	}
	return strings.Join(out, ",")
}

// upsertBaggageMember inserts or replaces key=val inside a comma-separated W3C baggage header value.
func upsertBaggageMember(existing, key, val string) string {
	member := fmt.Sprintf("%s=%s", key, val)
	if strings.TrimSpace(existing) == "" {
		return member
	}
	parts := strings.Split(existing, ",")
	out := make([]string, 0, len(parts)+1)
	replaced := false
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		eq := strings.Index(trimmed, "=")
		if eq > 0 && strings.TrimSpace(trimmed[:eq]) == key {
			if !replaced {
				out = append(out, member)
				replaced = true
			}
			continue
		}
		out = append(out, trimmed)
	}
	if !replaced {
		out = append(out, member)
	}
	return strings.Join(out, ",")
}
