# Custom runtimes & CRD-driven control planes

Klados natively clones Kubernetes `Deployment` and `StatefulSet` workloads and isolates PostgreSQL and Redis state. Many modern platforms also rely on **in-cluster control planes and CRD-driven runtimes**—such as agent runtimes (Agent Substrate), actor frameworks, workflow engines, or custom Kubernetes operators running in a dedicated namespace.

This guide explains the architectural pattern for integrating those runtimes with Klados preview environments safely, without cloning the control plane itself.

---

## Guides

- **[Agent Substrate](agent-substrate.md):** In-cluster shared Substrate control plane, per-preview `Actor` / `ActorTemplate` isolation via hooks, baseline-image caller cloning, and cross-namespace FQDN callbacks.

---

## Rule #1: Keep the control plane shared

Do **not** clone a cluster-wide or namespace-scoped operator/control plane per preview:

- Running two copies of an operator over shared CRDs causes split-brain reconciliation, webhook conflicts, and leader-election fights.
- Klados blocks cross-namespace cloning by default (`--allow-cross-namespace=false`) for tenant isolation.

Instead, leave the shared runtime control plane running in its own namespace and isolate **per-preview custom resources** (for example, `<template>-<preview>` and `<actor>-<preview>`) that point back to the preview environment's workloads.

---

## The four Klados primitives for custom runtimes

Combine a platform-owned `ServiceProfile` (`lockOverrides: true`) with four built-in Klados capabilities:

1. **Lifecycle hooks (`hooks.preProvision` & `hooks.postTeardown`):**
   - Run a short-lived Job with a profile-defined `serviceAccountName` granted RBAC on the target runtime's CRDs (caller hooks cannot set `serviceAccountName` under admission policy).
   - Hooks automatically receive `PREVIEW_ID`, `PREVIEW_NAMESPACE`, `BASE_NAMESPACE`, pre-created `KLADOS_PVC_<VOL>` names for `ephemeralPVC` volume overrides, and preview DB/Redis secrets. (For security, platform-owned `ServiceProfile` hooks ignore caller `spec.envOverrides` and reserved built-in variables—derive per-PR tags or manifests deterministically from `PREVIEW_ID`.)
   - Write dynamic names, tokens, or endpoints as `KEY=VALUE` or JSON to `$KLADOS_OUTPUT_FILE` (`/klados/outputs`, zero RBAC required) or `$KLADOS_OUTPUT_SECRET`. Klados persists those outputs in `prev-<preview>-secrets` and records completed `Once` hooks in `status.completedHooks`.
2. **Templated `configMapOverrides` & `routing.rewriteServiceUrls`:**
   - Clone and rewrite mounted setup/config files (such as `setup.yaml`) using `{{.PreviewName}}`, `{{.WorkloadName}}`, `{{.BaseNamespace}}`, `{{.TargetService}}`, and `{{.HookOutput.<KEY>}}`.
   - Enable `routing.rewriteServiceUrls: true` when setup files or environment variables also reference other swapped services in the same preview.
3. **Direct preview `Service` FQDN callbacks:**
   - Out-of-band workers, sandboxes, and spawned pods run outside any user's inbound HTTP request, so they do **not** automatically carry `baggage` or `x-preview-id` headers.
   - Point callbacks directly at the preview ClusterIP `Service` created by Klados:
     `http://<targetService>-<preview>.<baseNamespace>.svc.cluster.local:<port>`.
4. **Baseline-image caller cloning (optional `image`):**
   - When a PR only modifies custom runtime resources (such as an `ActorTemplate` or workflow definition) without changing the calling application's code, omit `image` on `spec.services[]` (or pass `--swap <service>` without `=<image>`).
   - Klados clones the calling workload using its **current baseline container image**, applies the preview `ConfigMap`/env overrides pointing to the preview custom resources, and leaves baseline traffic untouched—without CI having to look up the caller's baseline image tag.

---

## Cross-namespace checklist

When the runtime control plane or its spawned pods run in a **separate namespace** from `spec.baseNamespace`:

- **Always use FQDNs:** Short names like `http://core-api-pr-42:8080` only resolve inside `baseNamespace`. Use `http://{{.WorkloadName}}.{{.BaseNamespace}}.svc.cluster.local:8080`.
- **Allow cross-namespace `NetworkPolicy` egress:** Klados automatically clones `NetworkPolicy` resources inside `baseNamespace` (both workload policies and sibling peer policies), but does **not** mutate policies in foreign namespaces. Ensure policies in the runtime namespace allow egress to `baseNamespace` (or pods labeled `app.kubernetes.io/managed-by: klados`).
- **Account for `idleSleepAfter`:** Only north-south requests through `klados-proxy` wake a sleeping preview. Direct in-cluster ClusterIP callbacks from long-running async jobs will fail if the preview has scaled to `0`. Set `idleSleepAfter` longer than the maximum async execution time, or omit it for previews running long-lived background agents.
