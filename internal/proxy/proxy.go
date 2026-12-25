package proxy

import (
	"context"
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
