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

	meshSvc, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh")
	if err != nil {
		t.Fatalf("unexpected error for bare mesh option: %v", err)
	}
	if !meshSvc.MeshRouting || meshSvc.TargetService != "billing-service" {
		t.Fatalf("expected MeshRouting=true, got %+v", meshSvc)
	}

	meshExplicit, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh=true")
	if err != nil || !meshExplicit.MeshRouting {
		t.Fatalf("expected MeshRouting=true for mesh=true, got %+v err=%v", meshExplicit, err)
	}

	meshOff, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh=false")
	if err != nil || meshOff.MeshRouting {
		t.Fatalf("expected MeshRouting=false for mesh=false, got %+v err=%v", meshOff, err)
	}

	if _, err := parseSwapSpec("billing-service=reg/billing:mr-42,mesh=invalid"); err == nil {
		t.Fatalf("expected error for invalid mesh boolean value")
	}
}
