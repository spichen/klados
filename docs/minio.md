# MinIO and S3 Object Storage Isolation

Klados supports two clean, zero-hack patterns for isolating S3-compatible object storage per `PreviewEnvironment`:

1. **Ephemeral MinIO pod (`ephemeralServices`)** — Provisions a dedicated, password-protected, `NetworkPolicy`-isolated MinIO instance per preview with optional bucket seeding via `preProvision` hooks. Best for complete blast-radius isolation and zero staging bucket risk.
2. **Shared MinIO / AWS S3 per-preview buckets (`hooks.preProvision` + `hooks.postTeardown`)** — Creates an isolated preview bucket (e.g. `preview-pr-42-uploads`) on a shared MinIO cluster or AWS S3, emits `S3_BUCKET` via `$KLADOS_OUTPUT_FILE`, and deletes the bucket on teardown.

---

## Mode comparison

| Pattern | Isolation level | Works with | Cleanup |
| --- | --- | --- | --- |
| **Ephemeral MinIO (`ephemeralServices`)** | Dedicated MinIO pod, random root credentials, `NetworkPolicy` | Any S3 SDK (`@aws-sdk/client-s3`, `boto3`, `minio-go`) | Instant (Deployment, Service, Secrets deleted on teardown) |
| **Shared MinIO / AWS S3 bucket (`hooks`)** | Dedicated bucket or prefix per preview | Shared MinIO, AWS S3, Cloudflare R2, GCS S3-compat | `postTeardown` Job removes bucket and objects |

---

## Pattern 1: Ephemeral MinIO per preview (`ephemeralServices`)

Use a locked `ServiceProfile` with `ephemeralServices` to run a dedicated MinIO instance for every preview environment. Klados auto-generates random credentials in a protected Kubernetes `Secret`, projects `MINIO_ROOT_PASSWORD` via `SecretKeyRef` (never plaintext in PodSpec), exposes both the S3 API (`9000`) and Console (`9001`), and injects `S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY` into preview workloads and hooks:

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: media-api
  namespace: staging
spec:
  lockOverrides: true
  workloads:
    - targetService: media-api
      httpRouteRef: staging-gateway-route
      envOverrides:
        - name: S3_FORCE_PATH_STYLE
          value: "true"
        - name: S3_BUCKET
          value: "uploads"
  ephemeralServices:
    - name: minio
      image: minio/minio:RELEASE.2025-04-22T22-12-26Z
      port: 9000
      extraPorts:
        - name: console
          port: 9001
      readinessPath: /minio/health/ready
      args: ["server", "/data", "--console-address", ":9001"]
      generatedSecrets: ["root_password"]
      env:
        - name: MINIO_ROOT_USER
          value: "klados-preview"
        - name: MINIO_ROOT_PASSWORD
          value: "{{.GeneratedSecret.root_password}}" # mounted via SecretKeyRef
      injectEnv:
        S3_ENDPOINT: "{{.ServiceURL}}"
        AWS_ACCESS_KEY_ID: "klados-preview"
        AWS_SECRET_ACCESS_KEY: "{{.GeneratedSecret.root_password}}"
  hooks:
    preProvision:
      # Runs AFTER the ephemeral MinIO pod is ready; receives S3_ENDPOINT and AWS_* from prev-<name>-secrets.
      - name: minio-init-buckets
        image: minio/mc:latest
        command: ["/bin/sh", "-c"]
        args:
          - |
            set -eu
            mc alias set prev "$S3_ENDPOINT" "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY"
            mc mb --ignore-existing prev/uploads
            mc mb --ignore-existing prev/exports
```

> [!TIP]
> **Seeding fixtures from staging MinIO:** Mount read-only staging credentials onto the `minio-init-buckets` hook via `envFrom` inside the platform-owned `ServiceProfile`, add a `staging` alias, and run `mc mirror staging/fixtures prev/uploads` to copy lightweight test assets into each preview.

> [!NOTE]
> **Persisting larger preview uploads:** By default `/data` uses the container's ephemeral storage. If previews upload large files during testing, keep the ephemeral MinIO memory limit sized appropriately or use Pattern 2 against shared object storage.

---

## Pattern 2: Isolated bucket per preview on shared MinIO or AWS S3

If your staging cluster already runs a shared MinIO cluster (or AWS S3 / R2) and you prefer bucket-per-preview isolation without running a MinIO pod per PR, use `preProvision` and `postTeardown` hooks with `$KLADOS_OUTPUT_FILE`:

```yaml
apiVersion: klados.io/v1alpha1
kind: ServiceProfile
metadata:
  name: media-api
  namespace: staging
spec:
  lockOverrides: true
  workloads:
    - targetService: media-api
      httpRouteRef: staging-gateway-route
  hooks:
    preProvision:
      - name: s3-create-bucket
        image: minio/mc:latest
        serviceAccountName: preview-s3-provisioner
        envFrom:
          - secretRef:
              name: staging-minio-admin
        command: ["/bin/sh", "-c"]
        args:
          - |
            set -eu
            BUCKET="prev-${PREVIEW_ID}-uploads"
            mc alias set s3 "$STAGING_S3_ENDPOINT" "$STAGING_S3_ACCESS_KEY" "$STAGING_S3_SECRET_KEY"
            mc mb --ignore-existing "s3/${BUCKET}"
            printf 'S3_BUCKET=%s\n' "$BUCKET" > "$KLADOS_OUTPUT_FILE"
    postTeardown:
      - name: s3-delete-bucket
        image: minio/mc:latest
        serviceAccountName: preview-s3-provisioner
        envFrom:
          - secretRef:
              name: staging-minio-admin
        command: ["/bin/sh", "-c"]
        args:
          - |
            set -eu
            mc alias set s3 "$STAGING_S3_ENDPOINT" "$STAGING_S3_ACCESS_KEY" "$STAGING_S3_SECRET_KEY"
            mc rb --force "s3/prev-${PREVIEW_ID}-uploads" || true
        continueOnFailure: true
```

Klados automatically persists `S3_BUCKET` from `$KLADOS_OUTPUT_FILE` into the preview `Secret`, injects it into all preview workloads and init containers, and runs `s3-delete-bucket` via finalizer when the preview is deleted or its TTL expires.

---

## Policy & security guardrails

- Add your MinIO / `mc` images to `KladosPolicy.spec.allowedImageRegistries` (or mirror them into your private registry).
- Set `blockCustomEphemeralServices: true` and `blockCustomHooks: true` in `KladosPolicy` so only platform-owned `ServiceProfile`s can provision MinIO pods or reference `staging-minio-admin`.
- Generated MinIO credentials live in `eph-prev-<preview>-minio-auth`, which Klados protects from untrusted caller secret references automatically.
