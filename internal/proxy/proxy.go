package proxy

import (
	"context"
	"crypto/subtle"
	"fmt"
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

const AnnotationLastActiveAt = "klados.io/last-active-at"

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

	// AuthBearerToken requires "Authorization: Bearer <token>" on all proxied requests when non-empty (S3).
	AuthBearerToken string

	// AuthBasic requires HTTP Basic Auth matching "username:password" on all proxied requests when non-empty (S3).
	AuthBasic string

	// AuthForwardURL forwards request credentials (Cookie/Authorization/X-Forwarded-*) to an external
	// auth service (e.g. oauth2-proxy /oauth2/auth); only 2xx responses are allowed through (S3).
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

	rp := httputil.NewSingleHostReverseProxy(u)
	if cfg.Transport != nil {
		rp.Transport = cfg.Transport
	}
	origDirector := rp.Director
	rp.Director = func(req *http.Request) {
		origHost := req.Host
		origProto := "http"
		if req.TLS != nil {
			origProto = "https"
		} else if xf := req.Header.Get("X-Forwarded-Proto"); xf != "" {
			origProto = xf
		}
		origDirector(req)
		targetHost := cfg.UpstreamHost
		if targetHost == "" {
			targetHost = u.Host
		}
		req.Host = targetHost
		req.Header.Set("X-Forwarded-Host", origHost)
		req.Header.Set("X-Forwarded-Proto", origProto)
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

	// Authenticate before preview lookup/wake-up so unauthenticated callers cannot enumerate or wake previews (S3).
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
		http.Error(w, fmt.Sprintf("lookup preview: %v", err), http.StatusBadGateway)
		return
	}
	if preview == nil {
		http.Error(w, fmt.Sprintf("preview environment %q not found", subdomain), http.StatusNotFound)
		return
	}

	// Touch last-active-at (and wake if sleeping!).
	needsWake := preview.Status.Sleeping || preview.Status.Phase == previewv1alpha1.PhaseSleeping
	if err := h.touchActivity(r.Context(), preview, needsWake); err != nil && needsWake {
		http.Error(w, fmt.Sprintf("failed to wake sleeping preview %q: %v", preview.Name, err), http.StatusServiceUnavailable)
		return
	}

	if needsWake {
		if err := h.waitUntilReady(r.Context(), types.NamespacedName{Namespace: preview.Namespace, Name: preview.Name}); err != nil {
			http.Error(w, fmt.Sprintf("preview %q is waking up; timed out waiting for Ready: %v", preview.Name, err), http.StatusServiceUnavailable)
			return
		}
	}

	// Inject the preview routing header or append W3C baggage member (preserving existing baggage!).
	injectRoutingHeader(r.Header, preview)
	h.proxy.ServeHTTP(w, r)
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
		if cookie := r.Header.Get("Cookie"); cookie != "" {
			authReq.Header.Set("Cookie", cookie)
		}
		if authz := r.Header.Get("Authorization"); authz != "" {
			authReq.Header.Set("Authorization", authz)
		}
		proto := "http"
		if r.TLS != nil {
			proto = "https"
		} else if xf := r.Header.Get("X-Forwarded-Proto"); xf != "" {
			proto = xf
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
		defer resp.Body.Close()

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
			return p, nil
		}
	}
	return nil, nil
}

func (h *Handler) touchActivity(ctx context.Context, preview *previewv1alpha1.PreviewEnvironment, force bool) error {
	keyStr := preview.Namespace + "/" + preview.Name
	now := h.now()
	if !force {
		h.mu.Lock()
		last := h.lastTouched[keyStr]
		if !last.IsZero() && now.Sub(last) < h.Cfg.ActivityTouchInterval {
			h.mu.Unlock()
			return nil
		}
		h.lastTouched[keyStr] = now
		h.mu.Unlock()
	}

	nn := types.NamespacedName{Namespace: preview.Namespace, Name: preview.Name}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &previewv1alpha1.PreviewEnvironment{}
		if err := h.Client.Get(ctx, nn, latest); err != nil {
			return err
		}
		if latest.Annotations == nil {
			latest.Annotations = map[string]string{}
		}
		latest.Annotations[AnnotationLastActiveAt] = now.UTC().Format(time.RFC3339)
		return h.Client.Update(ctx, latest)
	})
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

// injectRoutingHeader sets either the W3C baggage member or the exact custom header on the upstream request.
// Any pre-existing preview header/baggage member of the same key is replaced so callers cannot spoof another preview.
func injectRoutingHeader(hdr http.Header, preview *previewv1alpha1.PreviewEnvironment) {
	val := preview.EffectiveHeaderValue()
	if preview.EffectiveUseBaggage() {
		baggageKey := preview.EffectiveBaggageKey()
		hdr.Set("baggage", upsertBaggageMember(hdr.Get("baggage"), baggageKey, val))
		return
	}
	hdr.Set(preview.EffectiveHeaderName(), val)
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
