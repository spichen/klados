package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

const (
	EphemeralPostgresComponent = "postgres-ephemeral"
	annotationTemplateHash     = "klados.io/template-hash"
	annotationPGInitPodKey     = "klados.io/pg-init-pod-key"
)

func computePodTemplateHash(tpl corev1.PodTemplateSpec) string {
	b, _ := json.Marshal(tpl)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

// Static POSIX shell script for ephemeral-schema initialization.
// Uses an atomic staging database ("<db>__init") renamed to "<db>" ONLY after schema/data
// and migration history rows have copied cleanly (P15, P16), with all identifiers passed
// strictly via env vars and psql stdin quoting (S8).
const ephemeralInitScript = `set -eu

EXISTS=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tA -v db_name="$KLADOS_DB_NAME" <<'EOSQL'
SELECT 1 FROM pg_database WHERE datname = :'db_name';
EOSQL
)
if [ "$EXISTS" = "1" ]; then
  exit 0
fi

INIT_DB="${KLADOS_DB_NAME}__init"
cleanup_init_db() {
  psql -h "$PGHOST" -U "$PGUSER" -d postgres -v init_db="$INIT_DB" <<'EOSQL' >/dev/null 2>&1 || true
DROP DATABASE IF EXISTS :"init_db" WITH (FORCE);
EOSQL
}
trap cleanup_init_db EXIT

psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -v init_db="$INIT_DB" <<'EOSQL'
DROP DATABASE IF EXISTS :"init_db" WITH (FORCE);
CREATE DATABASE :"init_db";
EOSQL

if [ "$KLADOS_COPY_MODE" = "schema" ]; then
  PGPASSWORD="${SRC_PGPASSWORD:-}" pg_dump -h "$SRC_PGHOST" -U "$SRC_PGUSER" -d "$KLADOS_DB_NAME" \
    --schema-only --no-owner --no-privileges -f /tmp/schema.sql
  psql -h "$PGHOST" -U "$PGUSER" -d "$INIT_DB" -v ON_ERROR_STOP=1 -f /tmp/schema.sql

  # Copy rows of any existing migration history tables so migration tools do not re-run old migrations (P16).
  MIG_LIST=$(PGPASSWORD="${SRC_PGPASSWORD:-}" psql -h "$SRC_PGHOST" -U "$SRC_PGUSER" -d "$KLADOS_DB_NAME" -tA \
    -v extra_tables="${KLADOS_MIGRATION_TABLES:-}" <<'EOSQL'
SELECT schemaname || '.' || tablename
FROM pg_tables
WHERE schemaname NOT LIKE 'pg_%' AND schemaname <> 'information_schema'
  AND (
    tablename IN (
      'schema_migrations', 'pgmigrations', '_prisma_migrations', 'knex_migrations', 'knex_migrations_lock',
      'typeorm_migrations', 'flyway_schema_history', 'alembic_version', 'goose_db_version',
      '__drizzle_migrations', 'mikro_orm_migrations', 'SequelizeMeta', 'sequelize_meta',
      'ar_internal_metadata', 'django_migrations', 'databasechangelog', 'databasechangeloglock'
    )
    OR (:'extra_tables' <> '' AND (tablename = ANY(string_to_array(:'extra_tables', ',')) OR (schemaname || '.' || tablename) = ANY(string_to_array(:'extra_tables', ','))))
  );
EOSQL
  )
  printf '%s\n' "$MIG_LIST" | while IFS= read -r tbl; do
    [ -n "$tbl" ] || continue
    PGPASSWORD="${SRC_PGPASSWORD:-}" pg_dump -h "$SRC_PGHOST" -U "$SRC_PGUSER" -d "$KLADOS_DB_NAME" \
      --data-only --no-owner --no-privileges -t "$tbl" -f /tmp/mig.sql
    psql -h "$PGHOST" -U "$PGUSER" -d "$INIT_DB" -v ON_ERROR_STOP=1 -f /tmp/mig.sql
  done
elif [ "$KLADOS_COPY_MODE" = "data" ]; then
  if [ -n "${KLADOS_SEED_TABLES:-}" ]; then
    set --
    OLD_IFS="$IFS"
    IFS=','
    for t in $KLADOS_SEED_TABLES; do
      [ -n "$t" ] && set -- "$@" -t "$t"
    done
    IFS="$OLD_IFS"
    PGPASSWORD="${SRC_PGPASSWORD:-}" pg_dump -h "$SRC_PGHOST" -U "$SRC_PGUSER" -d "$KLADOS_DB_NAME" \
      --no-owner --no-privileges "$@" -f /tmp/data.sql
  else
    PGPASSWORD="${SRC_PGPASSWORD:-}" pg_dump -h "$SRC_PGHOST" -U "$SRC_PGUSER" -d "$KLADOS_DB_NAME" \
      --no-owner --no-privileges -f /tmp/data.sql
  fi
  psql -h "$PGHOST" -U "$PGUSER" -d "$INIT_DB" -v ON_ERROR_STOP=1 -f /tmp/data.sql
fi

psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 \
  -v init_db="$INIT_DB" \
  -v db_name="$KLADOS_DB_NAME" <<'EOSQL'
ALTER DATABASE :"init_db" RENAME TO :"db_name";
EOSQL
trap - EXIT
`

// EphemeralSchemaProvisioner spins up a lightweight, password-protected, NetworkPolicy-isolated
// ephemeral Postgres Deployment + Service per PreviewEnvironment (mirrord db_branches pattern)
// and initializes each requested database in "empty", "schema" (pg_dump --schema-only), or "data" mode.
// Works on any Postgres/CNPG/Barman/RDS setup without needing file_copy_method=clone or CSI VolumeSnapshots.
type EphemeralSchemaProvisioner struct{}

func ephemeralPGName(previewName string) string {
	return safeKubeName("pg-ephem", previewName)
}

func ephemeralPGAuthSecretName(previewName string) string {
	return safeKubeName("pg-ephem-auth", previewName)
}

func ephemeralPGInitJobName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("prev-pg-init", previewName)
	}
	return safeKubeName("prev-pg-init", previewName, dbKey)
}

func ephemeralPGSelectorLabels(previewName string) map[string]string {
	return map[string]string{
		"klados.io/environment": previewName,
		"klados.io/component":   EphemeralPostgresComponent,
	}
}

func ephemeralPGManagedLabels(previewName string) map[string]string {
	l := ephemeralPGSelectorLabels(previewName)
	l["app.kubernetes.io/managed-by"] = "klados"
	return l
}

func effectiveCopyMode(db previewv1alpha1.PostgresDatabaseSpec) previewv1alpha1.PostgresCopyMode {
	if db.CopyMode != "" {
		return db.CopyMode
	}
	if db.ClusterRef != "" {
		return previewv1alpha1.PostgresCopyModeSchema
	}
	return previewv1alpha1.PostgresCopyModeEmpty
}

func (p *EphemeralSchemaProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return Result{}, fmt.Errorf("postgres is not enabled")
	}
	return p.ProvisionDatabase(ctx, c, preview, dbs[0], false, Options{})
}

func (p *EphemeralSchemaProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return true, nil
	}
	return p.TeardownDatabase(ctx, c, preview, dbs[0], false)
}

func (p *EphemeralSchemaProvisioner) ensureEphemeralServer(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	opts Options,
) (ready bool, host, adminPass string, err error) {
	ns := preview.Spec.BaseNamespace
	name := ephemeralPGName(preview.Name)
	authSecName := ephemeralPGAuthSecretName(preview.Name)
	selectorLabels := ephemeralPGSelectorLabels(preview.Name)
	managedLabels := ephemeralPGManagedLabels(preview.Name)

	adminPass, err = ensureRoleSecret(ctx, c, preview, ns, authSecName, "klados", opts)
	if err != nil {
		return false, "", "", err
	}

	var specImg string
	var resReq corev1.ResourceRequirements
	if preview.Spec.Postgres != nil {
		specImg = preview.Spec.Postgres.Image
		if preview.Spec.Postgres.Resources != nil {
			resReq = *preview.Spec.Postgres.Resources.DeepCopy()
		}
	}
	if len(resReq.Requests) == 0 && len(resReq.Limits) == 0 {
		resReq = corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("100m"),
				corev1.ResourceMemory: resource.MustParse("128Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1000m"),
				corev1.ResourceMemory: resource.MustParse("512Mi"),
			},
		}
	}
	image := specImg
	if image == "" {
		image = opts.PodDefaults.EffectivePostgresImage(DefaultPostgresImage)
	}

	// Run as the image's non-root postgres user with a matching fsGroup so official Postgres
	// images skip root chown/su-exec in docker-entrypoint.sh and start cleanly with all Linux
	// capabilities dropped (P17).
	uid := postgresContainerUIDGID(image, opts.PodDefaults)
	runAsNonRoot := true

	replicas := int32(1)
	podSpec := corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: &runAsNonRoot,
			RunAsUser:    &uid,
			RunAsGroup:   &uid,
			FSGroup:      &uid,
		},
		Containers: []corev1.Container{
			{
				Name:  "postgres",
				Image: image,
				Args: []string{
					"-c", "fsync=off",
					"-c", "synchronous_commit=off",
					"-c", "full_page_writes=off",
					"-c", "max_connections=100",
				},
				Env: []corev1.EnvVar{
					{Name: "POSTGRES_USER", Value: "klados"},
					{Name: "POSTGRES_DB", Value: "postgres"},
					{
						Name: "POSTGRES_PASSWORD",
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{Name: authSecName},
								Key:                  "password",
							},
						},
					},
					{Name: "PGDATA", Value: "/var/lib/postgresql/data/pgdata"},
				},
				Ports:     []corev1.ContainerPort{{Name: "postgres", ContainerPort: 5432, Protocol: corev1.ProtocolTCP}},
				Resources: resReq,
				VolumeMounts: []corev1.VolumeMount{
					{Name: "pgdata", MountPath: "/var/lib/postgresql/data"},
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(5432)},
					},
					InitialDelaySeconds: 2,
					PeriodSeconds:       2,
				},
			},
		},
		Volumes: []corev1.Volume{
			{Name: "pgdata", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		},
	}
	opts.PodDefaults.Apply(&podSpec)
	poddefaults.ApplyHelperSecurityDefaults(&podSpec)

	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: managedLabels},
		Spec:       podSpec,
	}
	tplHash := computePodTemplateHash(template)

	desiredDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   ns,
			Labels:      managedLabels,
			Annotations: map[string]string{annotationTemplateHash: tplHash},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: selectorLabels},
			Template: template,
		},
	}
	setOwnerRefIfSameNamespace(preview, desiredDeploy, opts.Scheme)

	deployReady := false
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &appsv1.Deployment{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existing)
		if apierrors.IsNotFound(getErr) {
			deployReady = false
			return c.Create(ctx, desiredDeploy.DeepCopy())
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Deployment", existing, preview.Name); ownerErr != nil {
			return ownerErr
		}

		prevHash := ""
		if existing.Annotations != nil {
			prevHash = existing.Annotations[annotationTemplateHash]
		}
		templateChanged := prevHash != tplHash
		replicasChanged := existing.Spec.Replicas == nil || *existing.Spec.Replicas != replicas
		if !templateChanged && !replicasChanged {
			if existing.Generation > 0 && existing.Status.ObservedGeneration > 0 &&
				(existing.Status.ObservedGeneration < existing.Generation || existing.Status.UpdatedReplicas < 1) {
				deployReady = false
			} else {
				deployReady = existing.Status.AvailableReplicas >= 1 || existing.Status.ReadyReplicas >= 1
			}
			return nil
		}

		existing.Labels = managedLabels
		if existing.Annotations == nil {
			existing.Annotations = map[string]string{}
		}
		existing.Annotations[annotationTemplateHash] = tplHash
		existing.Spec.Replicas = &replicas
		existing.Spec.Template = template
		setOwnerRefIfSameNamespace(preview, existing, opts.Scheme)
		if updateErr := c.Update(ctx, existing); updateErr != nil {
			return updateErr
		}
		if prevHash == "" && existing.Status.ObservedGeneration == existing.Generation {
			deployReady = existing.Status.AvailableReplicas >= 1 || existing.Status.ReadyReplicas >= 1
		} else {
			deployReady = false
		}
		return nil
	}); err != nil {
		return false, "", "", fmt.Errorf("reconcile ephemeral postgres deployment %s: %w", name, err)
	}

	desiredSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    managedLabels,
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: selectorLabels,
			Ports: []corev1.ServicePort{
				{Name: "postgres", Protocol: corev1.ProtocolTCP, Port: 5432, TargetPort: intstr.FromInt32(5432)},
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, desiredSvc, opts.Scheme)

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingSvc := &corev1.Service{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existingSvc)
		if apierrors.IsNotFound(getErr) {
			return c.Create(ctx, desiredSvc.DeepCopy())
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("Service", existingSvc, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existingSvc.Labels = managedLabels
		existingSvc.Spec.Selector = selectorLabels
		existingSvc.Spec.Ports = desiredSvc.Spec.Ports
		setOwnerRefIfSameNamespace(preview, existingSvc, opts.Scheme)
		return c.Update(ctx, existingSvc)
	}); err != nil {
		return false, "", "", fmt.Errorf("reconcile ephemeral postgres service %s: %w", name, err)
	}

	// Isolate ephemeral Postgres pod to pods belonging to this preview environment.
	proto := corev1.ProtocolTCP
	pgPort := intstr.FromInt32(5432)
	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    managedLabels,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: selectorLabels},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{
					Ports: []networkingv1.NetworkPolicyPort{{Protocol: &proto, Port: &pgPort}},
					From: []networkingv1.NetworkPolicyPeer{
						{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"klados.io/environment": preview.Name}}},
					},
				},
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, np, opts.Scheme)
	npErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingNP := &networkingv1.NetworkPolicy{}
		getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, existingNP)
		if apierrors.IsNotFound(getErr) {
			return c.Create(ctx, np.DeepCopy())
		}
		if getErr != nil {
			return getErr
		}
		if ownerErr := assertOwnedByPreview("NetworkPolicy", existingNP, preview.Name); ownerErr != nil {
			return ownerErr
		}
		existingNP.Labels = managedLabels
		existingNP.Spec = np.Spec
		setOwnerRefIfSameNamespace(preview, existingNP, opts.Scheme)
		return c.Update(ctx, existingNP)
	})
	if npErr != nil && !apierrors.IsForbidden(npErr) && !runtime.IsNotRegisteredError(npErr) {
		return false, "", "", fmt.Errorf("reconcile ephemeral postgres networkpolicy %s: %w", name, npErr)
	}

	return deployReady, fmt.Sprintf("%s.%s.svc", name, ns), adminPass, nil
}

func (p *EphemeralSchemaProvisioner) ProvisionDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
	opts Options,
) (Result, error) {
	ns := preview.Spec.BaseNamespace
	dbName := ExpectedDatabaseName(preview.Name, db, multiDB)
	if err := ValidatePGIdentifier(dbName); err != nil {
		return Result{}, fmt.Errorf("invalid database name: %w", err)
	}
	for _, t := range db.SeedTables {
		if t != "" {
			if err := ValidatePGTableName(t); err != nil {
				return Result{}, fmt.Errorf("invalid seedTable: %w", err)
			}
		}
	}
	for _, t := range db.MigrationTables {
		if t != "" {
			if err := ValidatePGTableName(t); err != nil {
				return Result{}, fmt.Errorf("invalid migrationTable: %w", err)
			}
		}
	}
	copyMode := effectiveCopyMode(db)
	copyLabel := "ephemeral-" + string(copyMode)

	serverReady, targetHost, adminPass, err := p.ensureEphemeralServer(ctx, c, preview, opts)
	if err != nil {
		return Result{}, err
	}
	if !serverReady {
		return Result{
			Ready:        false,
			LogicalName:  db.Name,
			Mode:         previewv1alpha1.PostgresModeEphemeralSchema,
			ClusterRef:   db.ClusterRef,
			DatabaseName: dbName,
			RoleName:     "klados",
			CopyMethod:   copyLabel,
			EnvVarName:   effectiveDBEnvVarName(db),
			Services:     append([]string(nil), db.Services...),
			Message:      fmt.Sprintf("Waiting for ephemeral Postgres Deployment %s to become ready", ephemeralPGName(preview.Name)),
		}, nil
	}

	// If this DB was already initialized and recorded Ready in Status.PostgresDatabases, and the
	// ephemeral Postgres pod has not restarted since that init completed (emptyDir intact), avoid
	// re-creating the init Job after Kubernetes ttlSecondsAfterFinished garbage-collects it.
	currentPodKey, _ := ephemeralServerPodKey(ctx, c, ns, preview.Name)
	restarted := ephemeralServerRestarted(ctx, c, ns, preview.Name)
	if isDatabaseAlreadyReady(preview, previewv1alpha1.PostgresModeEphemeralSchema, db.ClusterRef, dbName) && !restarted {
		connURL, envs := buildConnectionEnvVars(db, "klados", adminPass, targetHost, 5432, dbName)
		return Result{
			Ready:         true,
			LogicalName:   db.Name,
			Mode:          previewv1alpha1.PostgresModeEphemeralSchema,
			ClusterRef:    db.ClusterRef,
			DatabaseName:  dbName,
			RoleName:      "klados",
			CopyMethod:    copyLabel,
			ConnectionURL: connURL,
			EnvVarName:    effectiveDBEnvVarName(db),
			EnvVars:       envs,
			Services:      append([]string(nil), db.Services...),
			Message:       fmt.Sprintf("Ephemeral Postgres database %s ready (%s)", dbName, copyMode),
		}, nil
	}

	jobName := ephemeralPGInitJobName(preview.Name, db.Name, multiDB)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if err == nil && restarted && existing.Status.Succeeded > 0 && currentPodKey != "" &&
		(existing.Annotations == nil || existing.Annotations[annotationPGInitPodKey] != currentPodKey) {
		// Pod restarted while an older succeeded init Job still exists before TTL GC; delete it so init re-runs.
		bg := metav1.DeletePropagationBackground
		_ = c.Delete(ctx, existing, &client.DeleteOptions{PropagationPolicy: &bg})
		err = apierrors.NewNotFound(batchv1.Resource("jobs"), jobName)
	}
	if apierrors.IsNotFound(err) {
		extraEnv := []corev1.EnvVar{
			{Name: "KLADOS_DB_NAME", Value: dbName},
			{Name: "KLADOS_COPY_MODE", Value: string(copyMode)},
			{Name: "KLADOS_SEED_TABLES", Value: strings.Join(db.SeedTables, ",")},
			{Name: "KLADOS_MIGRATION_TABLES", Value: strings.Join(db.MigrationTables, ",")},
		}
		if copyMode == previewv1alpha1.PostgresCopyModeSchema || copyMode == previewv1alpha1.PostgresCopyModeData {
			if db.ClusterRef == "" {
				return Result{}, fmt.Errorf("ephemeral-schema with copyMode=%s requires clusterRef to dump from", copyMode)
			}
			srcUser, _, srcSecretName, credErr := resolveAppCredentials(ctx, c, ns, db.ClusterRef)
			if credErr != nil {
				return Result{}, fmt.Errorf("resolve source postgres credentials for %s: %w", db.ClusterRef, credErr)
			}
			srcHost := fmt.Sprintf("%s-rw.%s.svc", db.ClusterRef, ns)
			extraEnv = append(extraEnv,
				corev1.EnvVar{Name: "SRC_PGHOST", Value: srcHost},
				corev1.EnvVar{Name: "SRC_PGUSER", Value: srcUser},
			)
			if srcSecretName != "" {
				extraEnv = append(extraEnv, corev1.EnvVar{
					Name: "SRC_PGPASSWORD",
					ValueFrom: &corev1.EnvVarSource{
						SecretKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: srcSecretName},
							Key:                  "password",
							Optional:             boolPtr(true),
						},
					},
				})
			}
		}

		reflinkHelper := &ReflinkProvisioner{}
		job := reflinkHelper.buildSQLJob(ns, jobName, preview, targetHost, "klados", ephemeralPGAuthSecretName(preview.Name), ephemeralInitScript, extraEnv, opts)
		if currentPodKey != "" {
			if job.Annotations == nil {
				job.Annotations = map[string]string{}
			}
			job.Annotations[annotationPGInitPodKey] = currentPodKey
		}
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return Result{}, fmt.Errorf("create ephemeral postgres init job %s: %w", jobName, createErr)
		}
		return Result{
			Ready:        false,
			LogicalName:  db.Name,
			Mode:         previewv1alpha1.PostgresModeEphemeralSchema,
			ClusterRef:   db.ClusterRef,
			DatabaseName: dbName,
			RoleName:     "klados",
			CopyMethod:   copyLabel,
			EnvVarName:   effectiveDBEnvVarName(db),
			Services:     append([]string(nil), db.Services...),
			Message:      fmt.Sprintf("Initializing ephemeral Postgres database %s (%s) via job %s", dbName, copyMode, jobName),
		}, nil
	} else if err != nil {
		return Result{}, err
	}

	if existing.Status.Succeeded > 0 {
		recordEphemeralServerPodKey(ctx, c, ns, preview.Name)
		connURL, envs := buildConnectionEnvVars(db, "klados", adminPass, targetHost, 5432, dbName)
		return Result{
			Ready:         true,
			LogicalName:   db.Name,
			Mode:          previewv1alpha1.PostgresModeEphemeralSchema,
			ClusterRef:    db.ClusterRef,
			DatabaseName:  dbName,
			RoleName:      "klados",
			CopyMethod:    copyLabel,
			ConnectionURL: connURL,
			EnvVarName:    effectiveDBEnvVarName(db),
			EnvVars:       envs,
			Services:      append([]string(nil), db.Services...),
			Message:       fmt.Sprintf("Ephemeral Postgres database %s ready (%s)", dbName, copyMode),
		}, nil
	}

	if isJobFailed(existing) {
		return Result{}, fmt.Errorf("ephemeral postgres init job %s failed: %s", jobName, jobFailureMessage(existing))
	}

	return Result{
		Ready:        false,
		LogicalName:  db.Name,
		Mode:         previewv1alpha1.PostgresModeEphemeralSchema,
		ClusterRef:   db.ClusterRef,
		DatabaseName: dbName,
		RoleName:     "klados",
		CopyMethod:   copyLabel,
		EnvVarName:   effectiveDBEnvVarName(db),
		Services:     append([]string(nil), db.Services...),
		Message:      fmt.Sprintf("Waiting for ephemeral Postgres init job %s to complete", jobName),
	}, nil
}

func (p *EphemeralSchemaProvisioner) deleteInitJobOnly(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	dbKey string,
	multiDB bool,
) {
	bg := metav1.DeletePropagationBackground
	_ = c.Delete(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: preview.Spec.BaseNamespace, Name: ephemeralPGInitJobName(preview.Name, dbKey, multiDB)}}, &client.DeleteOptions{PropagationPolicy: &bg})
}

// ephemeralServerPodKey builds a deterministic fingerprint of the running ephemeral Postgres
// pod(s) and their restart counts so restarts trigger exactly one re-init rather than an infinite loop.
func ephemeralServerPodKey(ctx context.Context, c client.Client, ns, previewName string) (key string, hasRestart bool) {
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels(ephemeralPGSelectorLabels(previewName))); err != nil {
		return "", false
	}
	if len(pods.Items) == 0 {
		return "", false
	}
	parts := make([]string, 0, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		var totalRestarts int32
		for _, cs := range pod.Status.ContainerStatuses {
			totalRestarts += cs.RestartCount
		}
		if totalRestarts > 0 {
			hasRestart = true
		}
		id := string(pod.UID)
		if id == "" {
			id = pod.Name
		}
		parts = append(parts, fmt.Sprintf("%s:%d", id, totalRestarts))
	}
	sort.Strings(parts)
	return strings.Join(parts, ","), hasRestart
}

func recordEphemeralServerPodKey(ctx context.Context, c client.Client, ns, previewName string) {
	podKey, _ := ephemeralServerPodKey(ctx, c, ns, previewName)
	if podKey == "" {
		return
	}
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: ephemeralPGName(previewName)}, dep); err != nil {
		return
	}
	if dep.Annotations != nil && dep.Annotations[annotationPGInitPodKey] == podKey {
		return
	}
	base := dep.DeepCopy()
	if dep.Annotations == nil {
		dep.Annotations = map[string]string{}
	}
	dep.Annotations[annotationPGInitPodKey] = podKey
	_ = c.Patch(ctx, dep, client.MergeFrom(base))
}

func ephemeralServerRestarted(ctx context.Context, c client.Client, ns, previewName string) bool {
	podKey, hasRestart := ephemeralServerPodKey(ctx, c, ns, previewName)
	if podKey == "" {
		return false
	}
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: ephemeralPGName(previewName)}, dep); err == nil {
		if dep.Annotations != nil {
			if recorded := dep.Annotations[annotationPGInitPodKey]; recorded != "" {
				return recorded != podKey
			}
		}
	}
	return hasRestart
}

func deleteIfOwned(ctx context.Context, c client.Client, obj client.Object, kind, previewName string) error {
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if err := assertOwnedByPreview(kind, obj, previewName); err != nil {
		return nil // Never delete a colliding non-preview resource on teardown (W10).
	}
	if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (p *EphemeralSchemaProvisioner) TeardownDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
) (bool, error) {
	ns := preview.Spec.BaseNamespace
	name := ephemeralPGName(preview.Name)
	bg := metav1.DeletePropagationBackground

	_ = c.Delete(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: ephemeralPGInitJobName(preview.Name, db.Name, multiDB)}}, &client.DeleteOptions{PropagationPolicy: &bg})
	if err := deleteIfOwned(ctx, c, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}, "Deployment", preview.Name); err != nil {
		return false, err
	}
	if err := deleteIfOwned(ctx, c, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}, "Service", preview.Name); err != nil {
		return false, err
	}
	if err := deleteIfOwned(ctx, c, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: ephemeralPGAuthSecretName(preview.Name)}}, "Secret", preview.Name); err != nil {
		return false, err
	}
	if err := deleteIfOwned(ctx, c, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}, "NetworkPolicy", preview.Name); err != nil && !apierrors.IsForbidden(err) && !runtime.IsNotRegisteredError(err) {
		return false, err
	}
	return true, nil
}
