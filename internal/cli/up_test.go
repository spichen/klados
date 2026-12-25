package cli

import "testing"

func TestParseSwapSpec(t *testing.T) {
	svc, err := parseSwapSpec("api-service=registry.gitlab.com/org/api:mr-42,route=api-service-route,container=api,subdomain=api-42")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if svc.TargetService != "api-service" || svc.Image != "registry.gitlab.com/org/api:mr-42" ||
		svc.HTTPRouteRef != "api-service-route" || svc.ContainerName != "api" || svc.SubdomainPrefix != "api-42" {
		t.Fatalf("unexpected parsed ServiceOverride: %+v", svc)
	}

	if _, err := parseSwapSpec("missing-equals"); err == nil {
		t.Fatalf("expected error for missing '='")
	}
	if _, err := parseSwapSpec("api=img:1,unknown=foo"); err == nil {
		t.Fatalf("expected error for unknown option")
	}
}
