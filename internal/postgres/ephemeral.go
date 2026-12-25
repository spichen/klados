package postgres

import (
	"context"
	"fmt"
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
)

const EphemeralPostgresComponent = "postgres-ephemeral"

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

	replicas := int32(1)
	podSpec := corev1.PodSpec{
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

	desiredDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    managedLabels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: selectorLabels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: managedLabels},
				Spec:       podSpec,
			},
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
		existing.Labels = managedLabels
		existing.Spec.Replicas = &replicas
		existing.Spec.Template = desiredDeploy.Spec.Template
		setOwnerRefIfSameNamespace(preview, existing, opts.Scheme)
		if updateErr := c.Update(ctx, existing); updateErr != nil {
			return updateErr
		}
		deployReady = existing.Status.AvailableReplicas >= 1 || existing.Status.ReadyReplicas >= 1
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
	dbName := effectiveDBTemplate(db)
	if multiDB && db.Name != "" && db.TemplateDatabase == "" {
		dbName = db.Name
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
			ClusterRef:   db.ClusterRef,
			DatabaseName: dbName,
			RoleName:     "klados",
			CopyMethod:   copyLabel,
			EnvVarName:   effectiveDBEnvVarName(db),
			Services:     append([]string(nil), db.Services...),
			Message:      fmt.Sprintf("Waiting for ephemeral Postgres Deployment %s to become ready", ephemeralPGName(preview.Name)),
		}, nil
	}

	jobName := ephemeralPGInitJobName(preview.Name, db.Name, multiDB)
	existing := &batchv1.Job{}
	err = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
	if apierrors.IsNotFound(err) {
		var dumpBlock string
		var extraEnv []corev1.EnvVar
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

			dumpFlags := "--no-owner --no-privileges"
			if copyMode == previewv1alpha1.PostgresCopyModeSchema {
				dumpFlags += " --schema-only"
			} else if len(db.SeedTables) > 0 {
				var tblFlags []string
				for _, t := range db.SeedTables {
					if t != "" {
						tblFlags = append(tblFlags, fmt.Sprintf("-t %q", t))
					}
				}
				if len(tblFlags) > 0 {
					dumpFlags += " " + strings.Join(tblFlags, " ")
				}
			}

			dumpBlock = fmt.Sprintf(`PGPASSWORD="${SRC_PGPASSWORD:-}" pg_dump -h "$SRC_PGHOST" -U "$SRC_PGUSER" -d "%s" %s | psql -h "$PGHOST" -U "$PGUSER" -d "%s" -v ON_ERROR_STOP=1`,
				dbName, dumpFlags, dbName)
		}

		sqlScript := fmt.Sprintf(`set -euo pipefail
EXISTS=$(psql -h "$PGHOST" -U "$PGUSER" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '%s'")
if [ "$EXISTS" != "1" ]; then
  psql -h "$PGHOST" -U "$PGUSER" -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"%s\";"
  %s
fi
`, dbName, dbName, dumpBlock)

		reflinkHelper := &ReflinkProvisioner{}
		job := reflinkHelper.buildSQLJob(ns, jobName, preview, targetHost, "klados", ephemeralPGAuthSecretName(preview.Name), sqlScript, extraEnv, opts)
		if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return Result{}, fmt.Errorf("create ephemeral postgres init job %s: %w", jobName, createErr)
		}
		return Result{
			Ready:        false,
			LogicalName:  db.Name,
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
		connURL, envs := buildConnectionEnvVars(db, "klados", adminPass, targetHost, 5432, dbName)
		return Result{
			Ready:         true,
			LogicalName:   db.Name,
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
		ClusterRef:   db.ClusterRef,
		DatabaseName: dbName,
		RoleName:     "klados",
		CopyMethod:   copyLabel,
		EnvVarName:   effectiveDBEnvVarName(db),
		Services:     append([]string(nil), db.Services...),
		Message:      fmt.Sprintf("Waiting for ephemeral Postgres init job %s to complete", jobName),
	}, nil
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
	if err := c.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}); err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	if err := c.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}); err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	if err := c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: ephemeralPGAuthSecretName(preview.Name)}}); err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	if err := c.Delete(ctx, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) && !runtime.IsNotRegisteredError(err) {
		return false, err
	}
	return true, nil
}
