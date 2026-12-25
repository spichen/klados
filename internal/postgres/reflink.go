package postgres

import (
	"context"
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

// ReflinkProvisioner creates an isolated logical database and dedicated least-privilege role
// on a Postgres 18+ CNPG cluster using STRATEGY = FILE_COPY (CoW reflinks when file_copy_method = clone).
type ReflinkProvisioner struct {
	Image string
}

func (p *ReflinkProvisioner) postgresImage(defaults *poddefaults.Config) string {
	if p.Image != "" {
		return p.Image
	}
	return defaults.EffectivePostgresImage(DefaultPostgresImage)
}

func createJobName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("prev-pg-create", previewName)
	}
	return safeKubeName("prev-pg-create", previewName, dbKey)
}

func dropJobName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("prev-pg-drop", previewName)
	}
	return safeKubeName("prev-pg-drop", previewName, dbKey)
}

func roleSecretName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("prev-pg-role", previewName)
	}
	return safeKubeName("prev-pg-role", previewName, dbKey)
}

func (p *ReflinkProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return Result{}, fmt.Errorf("postgres is not enabled")
	}
	return p.ProvisionDatabase(ctx, c, preview, dbs[0], false, Options{})
}

func (p *ReflinkProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return true, nil
	}
	return p.TeardownDatabase(ctx, c, preview, dbs[0], false)
}

// detectClusterCopyMethod inspects the source CNPG Cluster spec for postgresql.parameters.file_copy_method (P11).
func detectClusterCopyMethod(ctx context.Context, c client.Client, ns, clusterRef string) string {
	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterRef}, cluster); err != nil {
		return "unknown"
	}
	val, found, _ := unstructured.NestedString(cluster.Object, "spec", "postgresql", "parameters", "file_copy_method")
	if found && val != "" {
		return val
	}
	return "copy"
}

// ensureRoleSecret gets or creates the per-preview least-privilege Postgres role credentials Secret (P4).
func ensureRoleSecret(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, secName, roleName string,
	opts Options,
) (string, error) {
	existing := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, existing)
	if err == nil {
		pass := string(existing.Data["password"])
		if pass == "" {
			pass = existing.StringData["password"]
		}
		if pass != "" {
			return pass, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", err
	}

	pass, genErr := generateRandomPassword(20)
	if genErr != nil {
		return "", fmt.Errorf("generate preview postgres role password: %w", genErr)
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secName,
			Namespace: ns,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "klados",
				"klados.io/environment":        preview.Name,
				"klados.io/component":          "postgres-role",
			},
		},
		Type: corev1.SecretTypeOpaque,
		StringData: map[string]string{
			"username": roleName,
			"password": pass,
		},
	}
	setOwnerRefIfSameNamespace(preview, sec, opts.Scheme)
	if createErr := c.Create(ctx, sec); createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			if getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: secName}, existing); getErr == nil {
				if p := string(existing.Data["password"]); p != "" {
					return p, nil
				}
				return existing.StringData["password"], nil
			}
		}
		return "", fmt.Errorf("create preview postgres role secret %s: %w", secName, createErr)
	}
	return pass, nil
}

func (p *ReflinkProvisioner) ProvisionDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
	opts Options,
) (Result, error) {
	dbName := SanitizeMultiDBName(preview.Name, db.Name, multiDB)
	roleName := SanitizeRoleName(preview.Name, db.Name, multiDB)
	templateDB := effectiveDBTemplate(db)
	ns := preview.Spec.BaseNamespace
	host := fmt.Sprintf("%s-rw.%s.svc", db.ClusterRef, ns)
	copyMethod := detectClusterCopyMethod(ctx, c, ns, db.ClusterRef)

	adminUser, _, adminSecretName, err := resolveAdminCredentials(ctx, c, ns, db.ClusterRef)
	if err != nil {
		return Result{}, fmt.Errorf("resolve postgres admin credentials: %w", err)
	}

	rSecName := roleSecretName(preview.Name, db.Name, multiDB)
	rolePass, err := ensureRoleSecret(ctx, c, preview, ns, rSecName, roleName, opts)
	if err != nil {
		return Result{}, err
	}

	jobName := createJobName(preview.Name, db.Name, multiDB)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if apierrors.IsNotFound(err) {
		terminateBlock := fmt.Sprintf(`ACTIVE=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tAc "SELECT count(*) FROM pg_stat_activity WHERE datname = '%s' AND pid <> pg_backend_pid()")
if [ "${ACTIVE:-0}" != "0" ]; then
  echo "ERROR: template database '%s' has ${ACTIVE} active connection(s). Use a dedicated idle template database or set terminateTemplateConnections: true." >&2
  exit 1
fi`, templateDB, templateDB)
		if db.TerminateTemplateConnections != nil && *db.TerminateTemplateConnections {
			terminateBlock = fmt.Sprintf(`psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '%s' AND pid <> pg_backend_pid();"`, templateDB)
		}

		// Create dedicated least-privilege role (P4), validate template DB & connections (P3),
		// check file_copy_method (P11), and clone with STRATEGY = FILE_COPY.
		sqlScript := fmt.Sprintf(`set -euo pipefail
COPY_METHOD=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tAc "SHOW file_copy_method;" 2>/dev/null || echo "unknown")
echo "Klados Postgres file_copy_method=${COPY_METHOD}"
if [ "$COPY_METHOD" != "clone" ]; then
  echo "WARNING: file_copy_method is '${COPY_METHOD}' (not 'clone'); CREATE DATABASE will perform a full file copy instead of CoW reflink." >&2
fi

TPL_EXISTS=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '%s'")
if [ "$TPL_EXISTS" != "1" ]; then
  echo "ERROR: template database '%s' does not exist on cluster '%s'." >&2
  exit 1
fi

psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "DO \$body\$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%s') THEN CREATE ROLE \"%s\" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT; END IF; END \$body\$;"
psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -v role_pass="$PREVIEW_ROLE_PASSWORD" -c "ALTER ROLE \"%s\" WITH LOGIN PASSWORD :'role_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;"

EXISTS=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '%s'")
if [ "$EXISTS" != "1" ]; then
  %s
  psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"%s\" WITH TEMPLATE \"%s\" OWNER \"%s\" STRATEGY = FILE_COPY;"
fi

psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "REVOKE ALL ON DATABASE \"%s\" FROM PUBLIC; GRANT ALL PRIVILEGES ON DATABASE \"%s\" TO \"%s\";"
psql -h "$PGHOST" -U "$PGUSER" -d "%s" -v ON_ERROR_STOP=1 -c "GRANT ALL ON SCHEMA public TO \"%s\"; GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO \"%s\"; GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO \"%s\"; ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO \"%s\"; ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO \"%s\";"
`,
			templateDB, templateDB, db.ClusterRef,
			roleName, roleName,
			roleName,
			dbName,
			terminateBlock,
			dbName, templateDB, roleName,
			dbName, dbName, roleName,
			dbName, roleName, roleName, roleName, roleName, roleName,
		)

		extraEnv := []corev1.EnvVar{
			{
				Name: "PREVIEW_ROLE_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: rSecName},
						Key:                  "password",
					},
				},
			},
		}

		job := p.buildSQLJob(ns, jobName, preview, host, adminUser, adminSecretName, sqlScript, extraEnv, opts)
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return Result{}, fmt.Errorf("create postgres reflink job: %w", createErr)
		}
		return Result{
			Ready:        false,
			LogicalName:  db.Name,
			ClusterRef:   db.ClusterRef,
			DatabaseName: dbName,
			RoleName:     roleName,
			CopyMethod:   copyMethod,
			EnvVarName:   effectiveDBEnvVarName(db),
			Services:     append([]string(nil), db.Services...),
			Message:      fmt.Sprintf("Provisioning Postgres database %s (role %s) via pg18-reflink job %s", dbName, roleName, jobName),
		}, nil
	} else if err != nil {
		return Result{}, err
	}

	if existing.Status.Succeeded > 0 {
		connURL, envs := buildConnectionEnvVars(db, roleName, rolePass, host, 5432, dbName)
		return Result{
			Ready:         true,
			LogicalName:   db.Name,
			ClusterRef:    db.ClusterRef,
			DatabaseName:  dbName,
			RoleName:      roleName,
			CopyMethod:    copyMethod,
			ConnectionURL: connURL,
			EnvVarName:    effectiveDBEnvVarName(db),
			EnvVars:       envs,
			Services:      append([]string(nil), db.Services...),
			Message:       fmt.Sprintf("Postgres database %s ready (pg18-reflink, role %s, file_copy_method=%s)", dbName, roleName, copyMethod),
		}, nil
	}

	// Check Job Failed condition in addition to BackoffLimit (P10).
	if isJobFailed(existing) {
		return Result{}, fmt.Errorf("postgres reflink job %s failed: %s", jobName, jobFailureMessage(existing))
	}

	return Result{
		Ready:        false,
		LogicalName:  db.Name,
		ClusterRef:   db.ClusterRef,
		DatabaseName: dbName,
		RoleName:     roleName,
		CopyMethod:   copyMethod,
		EnvVarName:   effectiveDBEnvVarName(db),
		Services:     append([]string(nil), db.Services...),
		Message:      fmt.Sprintf("Waiting for Postgres reflink job %s to complete", jobName),
	}, nil
}

func (p *ReflinkProvisioner) TeardownDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
) (bool, error) {
	dbName := SanitizeMultiDBName(preview.Name, db.Name, multiDB)
	roleName := SanitizeRoleName(preview.Name, db.Name, multiDB)
	ns := preview.Spec.BaseNamespace
	host := fmt.Sprintf("%s-rw.%s.svc", db.ClusterRef, ns)

	adminUser, _, adminSecretName, err := resolveAdminCredentials(ctx, c, ns, db.ClusterRef)
	if err != nil {
		return false, fmt.Errorf("resolve postgres admin credentials for teardown: %w", err)
	}

	jobName := dropJobName(preview.Name, db.Name, multiDB)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if apierrors.IsNotFound(err) {
		sqlScript := fmt.Sprintf(`set -euo pipefail
psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS \"%s\" WITH (FORCE);"
psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "DROP ROLE IF EXISTS \"%s\";"
`, dbName, roleName)

		job := p.buildSQLJob(ns, jobName, preview, host, adminUser, adminSecretName, sqlScript, nil, Options{})
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return false, fmt.Errorf("create postgres teardown job: %w", createErr)
		}
		return false, nil
	} else if err != nil {
		return false, err
	}

	if existing.Status.Succeeded > 0 {
		bg := metav1.DeletePropagationBackground
		_ = c.Delete(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: createJobName(preview.Name, db.Name, multiDB)}}, &client.DeleteOptions{PropagationPolicy: &bg})
		_ = c.Delete(ctx, existing, &client.DeleteOptions{PropagationPolicy: &bg})
		_ = c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: roleSecretName(preview.Name, db.Name, multiDB)}})
		return true, nil
	}

	if isJobFailed(existing) {
		return false, fmt.Errorf("postgres teardown job %s failed: %s", jobName, jobFailureMessage(existing))
	}

	return false, nil
}

func isJobFailed(job *batchv1.Job) bool {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	if job.Status.Failed > 0 && job.Spec.BackoffLimit != nil && job.Status.Failed >= *job.Spec.BackoffLimit {
		return true
	}
	return false
}

func jobFailureMessage(job *batchv1.Job) string {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			if cond.Message != "" {
				return cond.Message
			}
			if cond.Reason != "" {
				return cond.Reason
			}
		}
	}
	return fmt.Sprintf("failed after %d attempt(s)", job.Status.Failed)
}

func (p *ReflinkProvisioner) buildSQLJob(
	namespace, jobName string,
	preview *previewv1alpha1.PreviewEnvironment,
	host, user, secretName, script string,
	extraEnv []corev1.EnvVar,
	opts Options,
) *batchv1.Job {
	backoff := int32(3)
	ttl := int32(300)

	env := []corev1.EnvVar{
		{Name: "PGHOST", Value: host},
		{Name: "PGPORT", Value: "5432"},
		{Name: "PGUSER", Value: user},
	}
	if secretName != "" {
		env = append(env, corev1.EnvVar{
			Name: "PGPASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
					Key:                  "password",
					Optional:             boolPtr(true),
				},
			},
		})
	}
	env = append(env, extraEnv...)

	podSpec := corev1.PodSpec{
		// RestartPolicyNever ensures Kubernetes counts pod failures against BackoffLimit and keeps logs (P10).
		RestartPolicy: corev1.RestartPolicyNever,
		Containers: []corev1.Container{
			{
				Name:    "psql",
				Image:   p.postgresImage(opts.PodDefaults),
				Command: []string{"/bin/sh", "-c", script},
				Env:     env,
			},
		},
	}
	opts.PodDefaults.Apply(&podSpec)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "klados",
				"klados.io/environment":        preview.Name,
				"klados.io/component":          "postgres",
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app.kubernetes.io/managed-by": "klados",
						"klados.io/environment":        preview.Name,
						"klados.io/component":          "postgres",
					},
				},
				Spec: podSpec,
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, job, opts.Scheme)
	return job
}

func boolPtr(b bool) *bool { return &b }
