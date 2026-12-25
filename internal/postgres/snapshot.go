package postgres

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

var (
	cnpgClusterGVK = schema.GroupVersionKind{
		Group:   "postgresql.cnpg.io",
		Version: "v1",
		Kind:    "Cluster",
	}
	volumeSnapshotGVK = schema.GroupVersionKind{
		Group:   "snapshot.storage.k8s.io",
		Version: "v1",
		Kind:    "VolumeSnapshot",
	}
)

// SnapshotProvisioner bootstraps an isolated single-instance CloudNativePG Cluster
// from a CSI VolumeSnapshot of the staging cluster.
type SnapshotProvisioner struct{}

func ephemeralClusterName(previewName string) string {
	return "pg-prev-" + previewName
}

func ephemeralSnapshotName(previewName string) string {
	return "snap-prev-" + previewName
}

func (p *SnapshotProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error) {
	pg := preview.Spec.Postgres
	ns := preview.Spec.BaseNamespace
	dbName := effectiveTemplateDB(pg)

	snapshotName := pg.SourceSnapshotRef
	if snapshotName == "" {
		snapshotName = ephemeralSnapshotName(preview.Name)
		snap := &unstructured.Unstructured{}
		snap.SetGroupVersionKind(volumeSnapshotGVK)
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: snapshotName}, snap)
		if apierrors.IsNotFound(err) {
			newSnap := buildVolumeSnapshot(ns, snapshotName, preview.Name, pg.ClusterRef+"-1")
			if createErr := c.Create(ctx, newSnap); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				return Result{}, fmt.Errorf("create volume snapshot %s: %w", snapshotName, createErr)
			}
			return Result{
				Ready:        false,
				DatabaseName: dbName,
				EnvVarName:   effectiveEnvVarName(pg),
				Message:      fmt.Sprintf("Creating CSI VolumeSnapshot %s from %s-1", snapshotName, pg.ClusterRef),
			}, nil
		} else if err != nil {
			return Result{}, err
		}

		readyToUse, _, _ := unstructured.NestedBool(snap.Object, "status", "readyToUse")
		if !readyToUse {
			return Result{
				Ready:        false,
				DatabaseName: dbName,
				EnvVarName:   effectiveEnvVarName(pg),
				Message:      fmt.Sprintf("Waiting for VolumeSnapshot %s to become readyToUse", snapshotName),
			}, nil
		}
	}

	clusterName := ephemeralClusterName(preview.Name)
	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, cluster)
	if apierrors.IsNotFound(err) {
		newCluster := buildCNPGCluster(ns, clusterName, preview.Name, snapshotName)
		if createErr := c.Create(ctx, newCluster); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return Result{}, fmt.Errorf("create CNPG cluster %s: %w", clusterName, createErr)
		}
		return Result{
			Ready:        false,
			DatabaseName: dbName,
			EnvVarName:   effectiveEnvVarName(pg),
			Message:      fmt.Sprintf("Bootstrapping ephemeral CNPG Cluster %s from snapshot %s", clusterName, snapshotName),
		}, nil
	} else if err != nil {
		return Result{}, err
	}

	phase, _, _ := unstructured.NestedString(cluster.Object, "status", "phase")
	readyInstances, _, _ := unstructured.NestedInt64(cluster.Object, "status", "readyInstances")
	if phase != "Cluster in healthy state" && readyInstances < 1 {
		return Result{
			Ready:        false,
			DatabaseName: dbName,
			EnvVarName:   effectiveEnvVarName(pg),
			Message:      fmt.Sprintf("Waiting for CNPG Cluster %s to become healthy (phase: %s)", clusterName, phase),
		}, nil
	}

	user, pass, _, err := resolveClusterCredentials(ctx, c, ns, clusterName)
	if err != nil {
		return Result{}, err
	}
	if pass == "" {
		// Fall back to source cluster credentials if recovery preserved them.
		user, pass, _, err = resolveClusterCredentials(ctx, c, ns, pg.ClusterRef)
		if err != nil {
			return Result{}, err
		}
	}

	host := fmt.Sprintf("%s-rw.%s.svc", clusterName, ns)
	return Result{
		Ready:         true,
		DatabaseName:  dbName,
		ConnectionURL: buildPostgresURL(user, pass, host, 5432, dbName),
		EnvVarName:    effectiveEnvVarName(pg),
		Message:       fmt.Sprintf("Ephemeral CNPG Cluster %s healthy", clusterName),
	}, nil
}

func (p *SnapshotProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	pg := preview.Spec.Postgres
	ns := preview.Spec.BaseNamespace

	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	cluster.SetNamespace(ns)
	cluster.SetName(ephemeralClusterName(preview.Name))
	if err := c.Delete(ctx, cluster); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("delete ephemeral CNPG cluster: %w", err)
	}

	// Only delete the VolumeSnapshot if we created it (i.e. sourceSnapshotRef was not supplied).
	if pg.SourceSnapshotRef == "" {
		snap := &unstructured.Unstructured{}
		snap.SetGroupVersionKind(volumeSnapshotGVK)
		snap.SetNamespace(ns)
		snap.SetName(ephemeralSnapshotName(preview.Name))
		if err := c.Delete(ctx, snap); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("delete ephemeral volume snapshot: %w", err)
		}
	}

	return true, nil
}

func buildVolumeSnapshot(namespace, name, previewName, sourcePVC string) *unstructured.Unstructured {
	snap := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": namespace,
				"labels": map[string]interface{}{
					"app.kubernetes.io/managed-by": "preview-op",
					"preview.dev/environment":      previewName,
				},
			},
			"spec": map[string]interface{}{
				"source": map[string]interface{}{
					"persistentVolumeClaimName": sourcePVC,
				},
			},
		},
	}
	return snap
}

func buildCNPGCluster(namespace, name, previewName, snapshotName string) *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "postgresql.cnpg.io/v1",
			"kind":       "Cluster",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": namespace,
				"labels": map[string]interface{}{
					"app.kubernetes.io/managed-by": "preview-op",
					"preview.dev/environment":      previewName,
				},
			},
			"spec": map[string]interface{}{
				"instances": int64(1),
				"storage": map[string]interface{}{
					"size": "10Gi",
				},
				"bootstrap": map[string]interface{}{
					"recovery": map[string]interface{}{
						"volumeSnapshots": map[string]interface{}{
							"storage": map[string]interface{}{
								"name":     snapshotName,
								"kind":     "VolumeSnapshot",
								"apiGroup": "snapshot.storage.k8s.io",
							},
						},
					},
				},
			},
		},
	}
}
