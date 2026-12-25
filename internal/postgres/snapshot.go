package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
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
	volumeSnapshotListGVK = schema.GroupVersionKind{
		Group:   "snapshot.storage.k8s.io",
		Version: "v1",
		Kind:    "VolumeSnapshotList",
	}
)

// SnapshotProvisioner bootstraps an isolated single-instance CloudNativePG Cluster
// from CSI VolumeSnapshots of the staging cluster, preserving storage size, WAL volume,
// image, storageClass, extensions, resources, UIDs, and node placement (P5, P6, P7, P8, P9).
type SnapshotProvisioner struct{}

func ephemeralClusterName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("pg-prev", previewName)
	}
	return safeKubeName("pg-prev", previewName, dbKey)
}

func ephemeralSnapshotName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("snap-prev", previewName)
	}
	return safeKubeName("snap-prev", previewName, dbKey)
}

func ephemeralWALSnapshotName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return safeKubeName("snap-prev-wal", previewName)
	}
	return safeKubeName("snap-prev-wal", previewName, dbKey)
}

func (p *SnapshotProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return Result{}, fmt.Errorf("postgres is not enabled")
	}
	return p.ProvisionDatabase(ctx, c, preview, dbs[0], false, Options{})
}

func (p *SnapshotProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return true, nil
	}
	return p.TeardownDatabase(ctx, c, preview, dbs[0], false)
}

func snapshotWaitTimeout(db previewv1alpha1.PostgresDatabaseSpec) time.Duration {
	if db.SnapshotWaitTimeout != "" {
		if d, err := time.ParseDuration(db.SnapshotWaitTimeout); err == nil && d > 0 {
			return d
		}
	}
	return DefaultSnapshotTimeout
}

func (p *SnapshotProvisioner) ProvisionDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
	opts Options,
) (Result, error) {
	ns := preview.Spec.BaseNamespace
	dbName := effectiveDBTemplate(db)

	// Fetch source CNPG Cluster to derive storage size, WAL storage, primary instance, image,
	// storageClass, extensions, resources, UIDs, and placement (P5, P6, P7, P8).
	var sourceCluster *unstructured.Unstructured
	if db.ClusterRef != "" {
		sc := &unstructured.Unstructured{}
		sc.SetGroupVersionKind(cnpgClusterGVK)
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: db.ClusterRef}, sc); err == nil {
			sourceCluster = sc
		}
	}
	hasWALStorage := sourceClusterHasWALStorage(sourceCluster)

	autoLatest := db.AutoLatestSnapshot != nil && *db.AutoLatestSnapshot
	snapshotName := db.SourceSnapshotRef
	walSnapshotName := db.SourceWALSnapshotRef

	if snapshotName == "" && autoLatest {
		latestData, latestWAL, findErr := findLatestReadySnapshots(ctx, c, ns, db.ClusterRef)
		if findErr != nil {
			return Result{}, fmt.Errorf("find latest VolumeSnapshot for cluster %s: %w", db.ClusterRef, findErr)
		}
		if latestData == "" {
			// Fail with a clear message after SnapshotWaitTimeout instead of waiting forever (P9).
			waitStart := preview.CreationTimestamp.Time
			if !waitStart.IsZero() && opts.now().Sub(waitStart) > snapshotWaitTimeout(db) {
				return Result{}, fmt.Errorf("timed out after %s waiting for a ready VolumeSnapshot labeled cnpg.io/cluster=%s (if backups use Barman/object storage, no CSI VolumeSnapshots are created; use pg18-reflink mode or configure CNPG volumeSnapshot backups)",
					snapshotWaitTimeout(db), db.ClusterRef)
			}
			return Result{
				Ready:        false,
				LogicalName:  db.Name,
				Mode:         previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef:   db.ClusterRef,
				DatabaseName: dbName,
				EnvVarName:   effectiveDBEnvVarName(db),
				Services:     append([]string(nil), db.Services...),
				Message:      fmt.Sprintf("Waiting for a ready VolumeSnapshot labeled cnpg.io/cluster=%s", db.ClusterRef),
			}, nil
		}
		snapshotName = latestData
		if walSnapshotName == "" && hasWALStorage {
			walSnapshotName = latestWAL
		}
	}

	if snapshotName == "" {
		// Live snapshot mode: discover active primary instance PVC from CNPG Cluster status (P8).
		primaryPVC := resolvePrimaryInstancePVC(sourceCluster, db.ClusterRef)
		snapshotName = ephemeralSnapshotName(preview.Name, db.Name, multiDB)
		dataReady, err := ensureLiveVolumeSnapshot(ctx, c, preview, ns, snapshotName, primaryPVC, opts)
		if err != nil {
			return Result{}, err
		}

		walReady := true
		if hasWALStorage {
			walSnapshotName = ephemeralWALSnapshotName(preview.Name, db.Name, multiDB)
			walReady, err = ensureLiveVolumeSnapshot(ctx, c, preview, ns, walSnapshotName, primaryPVC+"-wal", opts)
			if err != nil {
				return Result{}, err
			}
		}

		if !dataReady || !walReady {
			msg := fmt.Sprintf("Waiting for VolumeSnapshot %s (from %s) to become readyToUse", snapshotName, primaryPVC)
			if hasWALStorage && !walReady {
				msg = fmt.Sprintf("Waiting for data/WAL VolumeSnapshots (%s, %s) to become readyToUse", snapshotName, walSnapshotName)
			}
			return Result{
				Ready:        false,
				LogicalName:  db.Name,
				Mode:         previewv1alpha1.PostgresModeSnapshotClone,
				ClusterRef:   db.ClusterRef,
				DatabaseName: dbName,
				EnvVarName:   effectiveDBEnvVarName(db),
				Services:     append([]string(nil), db.Services...),
				Message:      msg,
			}, nil
		}
	}

	clusterName := ephemeralClusterName(preview.Name, db.Name, multiDB)
	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, cluster)
	if apierrors.IsNotFound(err) {
		newCluster := buildCNPGCluster(ns, clusterName, preview, sourceCluster, snapshotName, walSnapshotName, opts)
		if createErr := c.Create(ctx, newCluster); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return Result{}, fmt.Errorf("create CNPG cluster %s: %w", clusterName, createErr)
		}
		return Result{
			Ready:        false,
			LogicalName:  db.Name,
			Mode:         previewv1alpha1.PostgresModeSnapshotClone,
			ClusterRef:   db.ClusterRef,
			DatabaseName: dbName,
			EnvVarName:   effectiveDBEnvVarName(db),
			Services:     append([]string(nil), db.Services...),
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
			LogicalName:  db.Name,
			Mode:         previewv1alpha1.PostgresModeSnapshotClone,
			ClusterRef:   db.ClusterRef,
			DatabaseName: dbName,
			EnvVarName:   effectiveDBEnvVarName(db),
			Services:     append([]string(nil), db.Services...),
			Message:      fmt.Sprintf("Waiting for CNPG Cluster %s to become healthy (phase: %s)", clusterName, phase),
		}, nil
	}

	// Prefer app credentials over superuser credentials (P4).
	user, pass, _, err := resolveAppCredentials(ctx, c, ns, clusterName)
	if err != nil {
		return Result{}, err
	}
	if pass == "" {
		user, pass, _, err = resolveAppCredentials(ctx, c, ns, db.ClusterRef)
		if err != nil {
			return Result{}, err
		}
	}

	host := fmt.Sprintf("%s-rw.%s.svc", clusterName, ns)
	connURL, envs := buildConnectionEnvVars(db, user, pass, host, 5432, dbName)
	return Result{
		Ready:         true,
		LogicalName:   db.Name,
		Mode:          previewv1alpha1.PostgresModeSnapshotClone,
		ClusterRef:    db.ClusterRef,
		DatabaseName:  dbName,
		RoleName:      user,
		CopyMethod:    "snapshot-clone",
		ConnectionURL: connURL,
		EnvVarName:    effectiveDBEnvVarName(db),
		EnvVars:       envs,
		Services:      append([]string(nil), db.Services...),
		Message:       fmt.Sprintf("Ephemeral CNPG Cluster %s healthy", clusterName),
	}, nil
}

func (p *SnapshotProvisioner) TeardownDatabase(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	db previewv1alpha1.PostgresDatabaseSpec,
	multiDB bool,
) (bool, error) {
	ns := preview.Spec.BaseNamespace

	cluster := &unstructured.Unstructured{}
	cluster.SetGroupVersionKind(cnpgClusterGVK)
	cluster.SetNamespace(ns)
	cluster.SetName(ephemeralClusterName(preview.Name, db.Name, multiDB))
	if err := c.Delete(ctx, cluster); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("delete ephemeral CNPG cluster: %w", err)
	}

	// Only delete VolumeSnapshots if we created them (not pre-existing or auto-discovered).
	autoLatest := db.AutoLatestSnapshot != nil && *db.AutoLatestSnapshot
	if db.SourceSnapshotRef == "" && !autoLatest {
		for _, snapName := range []string{
			ephemeralSnapshotName(preview.Name, db.Name, multiDB),
			ephemeralWALSnapshotName(preview.Name, db.Name, multiDB),
		} {
			snap := &unstructured.Unstructured{}
			snap.SetGroupVersionKind(volumeSnapshotGVK)
			snap.SetNamespace(ns)
			snap.SetName(snapName)
			if err := c.Delete(ctx, snap); err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("delete ephemeral volume snapshot %s: %w", snapName, err)
			}
		}
	}

	return true, nil
}

func ensureLiveVolumeSnapshot(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	ns, snapshotName, sourcePVC string,
	opts Options,
) (bool, error) {
	snap := &unstructured.Unstructured{}
	snap.SetGroupVersionKind(volumeSnapshotGVK)
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: snapshotName}, snap)
	if apierrors.IsNotFound(err) {
		newSnap := buildVolumeSnapshot(ns, snapshotName, preview, sourcePVC, opts)
		if createErr := c.Create(ctx, newSnap); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return false, fmt.Errorf("create volume snapshot %s: %w", snapshotName, createErr)
		}
		return false, nil
	} else if err != nil {
		return false, err
	}

	readyToUse, _, _ := unstructured.NestedBool(snap.Object, "status", "readyToUse")
	return readyToUse, nil
}

// resolvePrimaryInstancePVC returns the active primary instance PVC name from source CNPG Cluster status (P8).
func resolvePrimaryInstancePVC(sourceCluster *unstructured.Unstructured, clusterRef string) string {
	if sourceCluster != nil {
		if primary, found, _ := unstructured.NestedString(sourceCluster.Object, "status", "currentPrimary"); found && primary != "" {
			return primary
		}
		if primary, found, _ := unstructured.NestedString(sourceCluster.Object, "status", "targetPrimary"); found && primary != "" {
			return primary
		}
		if instances, found, _ := unstructured.NestedStringSlice(sourceCluster.Object, "status", "instanceNames"); found && len(instances) > 0 && instances[0] != "" {
			return instances[0]
		}
	}
	return clusterRef + "-1"
}

func sourceClusterHasWALStorage(sourceCluster *unstructured.Unstructured) bool {
	if sourceCluster == nil {
		return false
	}
	wal, found, _ := unstructured.NestedMap(sourceCluster.Object, "spec", "walStorage")
	return found && len(wal) > 0
}

// findLatestReadySnapshots discovers the newest readyToUse data VolumeSnapshot (and matching WAL snapshot if present)
// labeled cnpg.io/cluster=<clusterRef> (P7).
func findLatestReadySnapshots(ctx context.Context, c client.Client, namespace, clusterRef string) (dataSnap, walSnap string, err error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(volumeSnapshotListGVK)
	if err := c.List(ctx, list,
		client.InNamespace(namespace),
		client.MatchingLabels{"cnpg.io/cluster": clusterRef},
	); err != nil {
		return "", "", err
	}

	var bestData, bestWAL string
	var bestDataTime, bestWALTime time.Time
	var bestDataBackup string

	for i := range list.Items {
		item := &list.Items[i]
		labels := item.GetLabels()
		if labels["app.kubernetes.io/managed-by"] == "klados" {
			continue
		}
		readyToUse, _, _ := unstructured.NestedBool(item.Object, "status", "readyToUse")
		if !readyToUse {
			continue
		}

		ts := item.GetCreationTimestamp().Time
		if creationStr, found, _ := unstructured.NestedString(item.Object, "status", "creationTime"); found && creationStr != "" {
			if parsed, parseErr := time.Parse(time.RFC3339, creationStr); parseErr == nil {
				ts = parsed
			}
		}

		pvcRole := labels["cnpg.io/pvcRole"]
		isWAL := pvcRole == "PG_WAL" || strings.HasSuffix(item.GetName(), "-wal")
		if isWAL {
			if bestWAL == "" || ts.After(bestWALTime) || (ts.Equal(bestWALTime) && item.GetName() > bestWAL) {
				bestWAL = item.GetName()
				bestWALTime = ts
			}
			continue
		}

		if bestData == "" || ts.After(bestDataTime) || (ts.Equal(bestDataTime) && item.GetName() > bestData) {
			bestData = item.GetName()
			bestDataTime = ts
			bestDataBackup = labels["cnpg.io/backupName"]
		}
	}

	// If the chosen data snapshot belongs to a CNPG Backup, prefer the WAL snapshot from the exact same backup.
	if bestDataBackup != "" {
		for i := range list.Items {
			item := &list.Items[i]
			labels := item.GetLabels()
			if labels["cnpg.io/backupName"] == bestDataBackup &&
				(labels["cnpg.io/pvcRole"] == "PG_WAL" || strings.HasSuffix(item.GetName(), "-wal")) {
				readyToUse, _, _ := unstructured.NestedBool(item.Object, "status", "readyToUse")
				if readyToUse {
					bestWAL = item.GetName()
					break
				}
			}
		}
	}

	return bestData, bestWAL, nil
}

func buildVolumeSnapshot(namespace, name string, preview *previewv1alpha1.PreviewEnvironment, sourcePVC string, opts Options) *unstructured.Unstructured {
	snap := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": namespace,
				"labels": map[string]interface{}{
					"app.kubernetes.io/managed-by": "klados",
					"klados.io/environment":        preview.Name,
					"klados.io/component":          "postgres",
				},
			},
			"spec": map[string]interface{}{
				"source": map[string]interface{}{
					"persistentVolumeClaimName": sourcePVC,
				},
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, snap, opts.Scheme)
	return snap
}

// buildCNPGCluster constructs an ephemeral CNPG Cluster derived from sourceCluster's spec
// (storage size/class, walStorage, imageName, extensions, resources, UIDs, placement) (P5, P6, P7).
func buildCNPGCluster(
	namespace, name string,
	preview *previewv1alpha1.PreviewEnvironment,
	sourceCluster *unstructured.Unstructured,
	snapshotName, walSnapshotName string,
	opts Options,
) *unstructured.Unstructured {
	spec := map[string]interface{}{
		"instances": int64(1),
		"storage": map[string]interface{}{
			"size": "10Gi",
		},
	}

	if sourceCluster != nil {
		if srcSpec, found, _ := unstructured.NestedMap(sourceCluster.Object, "spec"); found {
			// Copy safe configuration fields from source CNPG cluster.
			// Explicitly do NOT copy backup, externalClusters, replicationSlots, primaryUpdateStrategy, or bootstrap
			// so the preview cluster never writes to staging's Barman archive.
			copyKeys := []string{
				"imageName",
				"imageCatalogRef",
				"imagePullPolicy",
				"imagePullSecrets",
				"postgresUID",
				"postgresGID",
				"storage",
				"walStorage",
				"postgresql",
				"resources",
				"affinity",
				"nodeSelector",
				"tolerations",
				"priorityClassName",
				"seccompProfile",
				"env",
			}
			for _, k := range copyKeys {
				if val, ok := srcSpec[k]; ok {
					spec[k] = deepCopyValue(val)
				}
			}
		}
	}

	// Ensure storage.size has at least a sensible default if missing.
	if st, ok := spec["storage"].(map[string]interface{}); !ok || st["size"] == nil {
		if st == nil {
			st = map[string]interface{}{}
		}
		if _, hasTemplate := st["pvcTemplate"]; !hasTemplate {
			st["size"] = "10Gi"
		}
		spec["storage"] = st
	}

	volSnapshots := map[string]interface{}{
		"storage": map[string]interface{}{
			"name":     snapshotName,
			"kind":     "VolumeSnapshot",
			"apiGroup": "snapshot.storage.k8s.io",
		},
	}
	if walSnapshotName != "" {
		volSnapshots["walStorage"] = map[string]interface{}{
			"name":     walSnapshotName,
			"kind":     "VolumeSnapshot",
			"apiGroup": "snapshot.storage.k8s.io",
		}
	}

	spec["instances"] = int64(1)
	spec["bootstrap"] = map[string]interface{}{
		"recovery": map[string]interface{}{
			"volumeSnapshots": volSnapshots,
		},
	}

	cluster := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "postgresql.cnpg.io/v1",
			"kind":       "Cluster",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": namespace,
				"labels": map[string]interface{}{
					"app.kubernetes.io/managed-by": "klados",
					"klados.io/environment":        preview.Name,
					"klados.io/component":          "postgres",
				},
			},
			"spec": spec,
		},
	}
	setOwnerRefIfSameNamespace(preview, cluster, opts.Scheme)
	return cluster
}

func deepCopyValue(v interface{}) interface{} {
	switch tv := v.(type) {
	case map[string]interface{}:
		cp := make(map[string]interface{}, len(tv))
		for k, val := range tv {
			cp[k] = deepCopyValue(val)
		}
		return cp
	case []interface{}:
		cp := make([]interface{}, len(tv))
		for i, val := range tv {
			cp[i] = deepCopyValue(val)
		}
		return cp
	default:
		return v
	}
}
