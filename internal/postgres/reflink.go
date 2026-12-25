package postgres

import (
	"context"
	"fmt"
	"os"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

// ReflinkProvisioner creates an isolated logical database on a Postgres 18+ CNPG cluster
// using STRATEGY = FILE_COPY (which uses copy-on-write reflinks when file_copy_method = clone).
type ReflinkProvisioner struct {
	Image string
}

func (p *ReflinkProvisioner) postgresImage() string {
	if p.Image != "" {
		return p.Image
	}
	if envImg := os.Getenv("PREVIEW_OP_POSTGRES_IMAGE"); envImg != "" {
		return envImg
	}
	return DefaultPostgresImage
}

func createJobName(previewName string) string {
	return "prev-pg-create-" + previewName
}

func dropJobName(previewName string) string {
	return "prev-pg-drop-" + previewName
}

func (p *ReflinkProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error) {
	pg := preview.Spec.Postgres
	dbName := SanitizeDBName(preview.Name)
	templateDB := effectiveTemplateDB(pg)
	ns := preview.Spec.BaseNamespace
	host := fmt.Sprintf("%s-rw.%s.svc", pg.ClusterRef, ns)

	user, pass, secretName, err := resolveClusterCredentials(ctx, c, ns, pg.ClusterRef)
	if err != nil {
		return Result{}, fmt.Errorf("resolve postgres credentials: %w", err)
	}

	jobName := createJobName(preview.Name)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if apierrors.IsNotFound(err) {
		sqlScript := fmt.Sprintf(`set -euo pipefail
EXISTS=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '%s'")
if [ "$EXISTS" != "1" ]; then
  psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"%s\" WITH TEMPLATE \"%s\" STRATEGY = FILE_COPY;"
fi
`, dbName, dbName, templateDB)

		job := p.buildSQLJob(ns, jobName, preview.Name, host, user, secretName, sqlScript)
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return Result{}, fmt.Errorf("create postgres reflink job: %w", createErr)
		}
		return Result{
			Ready:        false,
			DatabaseName: dbName,
			EnvVarName:   effectiveEnvVarName(pg),
			Message:      fmt.Sprintf("Provisioning Postgres database %s via pg18-reflink job %s", dbName, jobName),
		}, nil
	} else if err != nil {
		return Result{}, err
	}

	if existing.Status.Succeeded > 0 {
		return Result{
			Ready:         true,
			DatabaseName:  dbName,
			ConnectionURL: buildPostgresURL(user, pass, host, 5432, dbName),
			EnvVarName:    effectiveEnvVarName(pg),
			Message:       fmt.Sprintf("Postgres database %s ready (pg18-reflink)", dbName),
		}, nil
	}

	if existing.Status.Failed > 0 && existing.Spec.BackoffLimit != nil && existing.Status.Failed >= *existing.Spec.BackoffLimit {
		return Result{}, fmt.Errorf("postgres reflink job %s failed after %d attempts", jobName, existing.Status.Failed)
	}

	return Result{
		Ready:        false,
		DatabaseName: dbName,
		EnvVarName:   effectiveEnvVarName(pg),
		Message:      fmt.Sprintf("Waiting for Postgres reflink job %s to complete", jobName),
	}, nil
}

func (p *ReflinkProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	pg := preview.Spec.Postgres
	dbName := SanitizeDBName(preview.Name)
	ns := preview.Spec.BaseNamespace
	host := fmt.Sprintf("%s-rw.%s.svc", pg.ClusterRef, ns)

	user, _, secretName, err := resolveClusterCredentials(ctx, c, ns, pg.ClusterRef)
	if err != nil {
		return false, fmt.Errorf("resolve postgres credentials for teardown: %w", err)
	}

	jobName := dropJobName(preview.Name)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if apierrors.IsNotFound(err) {
		sqlScript := fmt.Sprintf(`set -euo pipefail
psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS \"%s\" WITH (FORCE);"
`, dbName)

		job := p.buildSQLJob(ns, jobName, preview.Name, host, user, secretName, sqlScript)
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return false, fmt.Errorf("create postgres teardown job: %w", createErr)
		}
		return false, nil
	} else if err != nil {
		return false, err
	}

	if existing.Status.Succeeded > 0 {
		// Clean up both create and drop jobs.
		bg := metav1.DeletePropagationBackground
		_ = c.Delete(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: createJobName(preview.Name)}}, &client.DeleteOptions{PropagationPolicy: &bg})
		_ = c.Delete(ctx, existing, &client.DeleteOptions{PropagationPolicy: &bg})
		return true, nil
	}

	if existing.Status.Failed > 0 && existing.Spec.BackoffLimit != nil && existing.Status.Failed >= *existing.Spec.BackoffLimit {
		return false, fmt.Errorf("postgres teardown job %s failed", jobName)
	}

	return false, nil
}

func (p *ReflinkProvisioner) buildSQLJob(namespace, jobName, previewName, host, user, secretName, script string) *batchv1.Job {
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

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "preview-op",
				"preview.dev/environment":      previewName,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app.kubernetes.io/managed-by": "preview-op",
						"preview.dev/environment":      previewName,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyOnFailure,
					Containers: []corev1.Container{
						{
							Name:    "psql",
							Image:   p.postgresImage(),
							Command: []string{"/bin/sh", "-c", script},
							Env:     env,
						},
					},
				},
			},
		},
	}
}

func boolPtr(b bool) *bool { return &b }
