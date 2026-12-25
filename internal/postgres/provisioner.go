package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

const (
	DefaultTemplateDatabase = "staging"
	DefaultEnvVarName       = "DATABASE_URL"
	DefaultPostgresImage    = "postgres:18-alpine"
	DefaultSnapshotTimeout  = 2 * time.Minute
)

var (
	nonAlnumRegex          = regexp.MustCompile(`[^a-z0-9_]+`)
	validPGIdentifierRegex = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_-]{0,62}$`)
	validPGTableRegex      = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_.-]{0,127}$`)
)

// postgresContainerUIDGID returns the standard non-root UID/GID for the official Postgres
// container image (70 on Alpine images, 999 on Debian-based images) (P17).
func postgresContainerUIDGID(image string) int64 {
	if strings.Contains(strings.ToLower(image), "alpine") {
		return 70
	}
	return 999
}

// ValidatePGIdentifier ensures a PostgreSQL database/role identifier contains only safe characters (S8).
func ValidatePGIdentifier(name string) error {
	if !validPGIdentifierRegex.MatchString(name) {
		return fmt.Errorf("invalid PostgreSQL identifier %q: must match %s", name, validPGIdentifierRegex.String())
	}
	return nil
}

// ValidatePGTableName ensures a table name (or schema.table) contains only safe characters (S8).
func ValidatePGTableName(name string) error {
	if !validPGTableRegex.MatchString(name) {
		return fmt.Errorf("invalid PostgreSQL table name %q: must match %s", name, validPGTableRegex.String())
	}
	return nil
}

// Options configures runtime dependencies for Postgres provisioners.
type Options struct {
	Scheme      *runtime.Scheme
	PodDefaults *poddefaults.Config
	Now         func() time.Time
}

func (o Options) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now().UTC()
}

// Result represents the current state of Postgres provisioning for one database entry.
type Result struct {
	Ready         bool
	LogicalName   string
	Mode          previewv1alpha1.PostgresMode
	ClusterRef    string
	DatabaseName  string
	RoleName      string
	CopyMethod    string
	ConnectionURL string
	EnvVarName    string
	EnvVars       map[string]string
	Services      []string
	Message       string
}

// Provisioner manages database isolation lifecycle for a single database entry.
type Provisioner interface {
	Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error)
	Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error)
}

// DatabaseProvisioner supports provisioning one PostgresDatabaseSpec inside a multi-database PreviewEnvironment.
type DatabaseProvisioner interface {
	Provisioner
	ProvisionDatabase(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, db previewv1alpha1.PostgresDatabaseSpec, multiDB bool, opts Options) (Result, error)
	TeardownDatabase(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, db previewv1alpha1.PostgresDatabaseSpec, multiDB bool) (bool, error)
}

// NewProvisioner returns the appropriate DatabaseProvisioner for the given PostgresMode.
func NewProvisioner(mode previewv1alpha1.PostgresMode) DatabaseProvisioner {
	switch mode {
	case previewv1alpha1.PostgresModeSnapshotClone:
		return &SnapshotProvisioner{}
	case previewv1alpha1.PostgresModeEphemeralSchema:
		return &EphemeralSchemaProvisioner{}
	case previewv1alpha1.PostgresModeShared:
		return &SharedProvisioner{}
	default:
		return &ReflinkProvisioner{}
	}
}

// ProvisionAll provisions every database configured in preview.Spec.Postgres (P1).
func ProvisionAll(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, opts Options) ([]Result, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return nil, nil
	}
	multiDB := len(dbs) > 1
	results := make([]Result, 0, len(dbs))
	for _, db := range dbs {
		if db.ClusterRef == "" && db.Mode != previewv1alpha1.PostgresModeEphemeralSchema {
			return nil, fmt.Errorf("postgres database %q requires clusterRef", db.Name)
		}
		prov := NewProvisioner(db.Mode)
		res, err := prov.ProvisionDatabase(ctx, c, preview, db, multiDB, opts)
		if err != nil {
			return nil, err
		}
		results = append(results, res)
	}
	return results, nil
}

// TeardownAll tears down every database configured in preview.Spec.Postgres using default options.
func TeardownAll(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	return TeardownAllWithOptions(ctx, c, preview, Options{})
}

// TeardownAllWithOptions tears down every database configured in preview.Spec.Postgres,
// preserving operator PodDefaults (nodeSelector, tolerations, imagePullSecrets, custom postgres image)
// and Scheme so teardown Jobs succeed in air-gapped and tainted clusters.
func TeardownAllWithOptions(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, opts Options) (bool, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return true, nil
	}
	multiDB := len(dbs) > 1
	allDone := true
	for _, db := range dbs {
		if db.ClusterRef == "" && db.Mode != previewv1alpha1.PostgresModeEphemeralSchema {
			continue
		}
		prov := NewProvisioner(db.Mode)
		var (
			done bool
			err  error
		)
		if rp, ok := prov.(*ReflinkProvisioner); ok {
			done, err = rp.TeardownDatabaseWithOptions(ctx, c, preview, db, multiDB, opts)
		} else {
			done, err = prov.TeardownDatabase(ctx, c, preview, db, multiDB)
		}
		if err != nil {
			return false, err
		}
		if !done {
			allDone = false
		}
	}
	return allDone, nil
}

// inferStatusMode returns the PostgresMode for a PostgresDatabaseStatus entry,
// falling back to CopyMethod for statuses written before Mode was recorded.
func inferStatusMode(st previewv1alpha1.PostgresDatabaseStatus) previewv1alpha1.PostgresMode {
	if st.Mode != "" {
		return st.Mode
	}
	switch {
	case st.CopyMethod == "shared":
		return previewv1alpha1.PostgresModeShared
	case st.CopyMethod == "snapshot-clone":
		return previewv1alpha1.PostgresModeSnapshotClone
	case strings.HasPrefix(st.CopyMethod, "ephemeral-"):
		return previewv1alpha1.PostgresModeEphemeralSchema
	default:
		return previewv1alpha1.PostgresModeReflink
	}
}

// ExpectedDatabaseName computes the exact target PostgreSQL database name for a database spec
// across all provisioners and TeardownStaleDatabases so creation and stale cleanup never drift.
func ExpectedDatabaseName(previewName string, db previewv1alpha1.PostgresDatabaseSpec, multiDB bool) string {
	mode := db.Mode
	if mode == "" {
		mode = previewv1alpha1.PostgresModeReflink
	}
	switch mode {
	case previewv1alpha1.PostgresModeReflink:
		return SanitizeMultiDBName(previewName, db.Name, multiDB)
	case previewv1alpha1.PostgresModeEphemeralSchema:
		if multiDB && db.Name != "" && db.TemplateDatabase == "" {
			return db.Name
		}
		return effectiveDBTemplate(db)
	default:
		return effectiveDBTemplate(db)
	}
}

// isDatabaseAlreadyReady returns true if preview.Status.PostgresDatabases already records
// (mode, clusterRef, dbName) as Ready, preventing Job recreation after K8s ttlSecondsAfterFinished
// garbage-collects finished create/init Jobs.
func isDatabaseAlreadyReady(
	preview *previewv1alpha1.PreviewEnvironment,
	mode previewv1alpha1.PostgresMode,
	clusterRef, dbName string,
) bool {
	if preview == nil {
		return false
	}
	for _, st := range preview.Status.PostgresDatabases {
		if st.Ready && inferStatusMode(st) == mode && st.ClusterRef == clusterRef && st.Database == dbName {
			return true
		}
	}
	return false
}

// assertOwnedByPreview refuses to update or delete an existing resource not labeled as owned by previewName (W10).
func assertOwnedByPreview(kind string, obj metav1.Object, previewName string) error {
	if obj == nil {
		return nil
	}
	l := obj.GetLabels()
	if l == nil || l["app.kubernetes.io/managed-by"] != "klados" || l["klados.io/environment"] != previewName {
		return fmt.Errorf("refusing to modify existing %s %s/%s not owned by preview %q (name collision)",
			kind, obj.GetNamespace(), obj.GetName(), previewName)
	}
	return nil
}

// TeardownStaleDatabases cleans up any previously provisioned Postgres databases from prevStatuses
// that are no longer in desiredDBs or have changed mode/cluster/database name.
func TeardownStaleDatabases(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	prevStatuses []previewv1alpha1.PostgresDatabaseStatus,
	desiredDBs []previewv1alpha1.PostgresDatabaseSpec,
) (bool, error) {
	return TeardownStaleDatabasesWithOptions(ctx, c, preview, prevStatuses, desiredDBs, Options{})
}

// TeardownStaleDatabasesWithOptions cleans up stale Postgres databases while propagating operator Options.
func TeardownStaleDatabasesWithOptions(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	prevStatuses []previewv1alpha1.PostgresDatabaseStatus,
	desiredDBs []previewv1alpha1.PostgresDatabaseSpec,
	opts Options,
) (bool, error) {
	if len(prevStatuses) == 0 {
		return true, nil
	}

	desiredMulti := len(desiredDBs) > 1
	hasDesiredEphemeral := false
	type dbKey struct {
		mode       previewv1alpha1.PostgresMode
		clusterRef string
		database   string
	}
	desiredSet := make(map[dbKey]struct{}, len(desiredDBs))
	for _, db := range desiredDBs {
		mode := db.Mode
		if mode == "" {
			mode = previewv1alpha1.PostgresModeReflink
		}
		if mode == previewv1alpha1.PostgresModeEphemeralSchema {
			hasDesiredEphemeral = true
		}
		dbName := ExpectedDatabaseName(preview.Name, db, desiredMulti)
		desiredSet[dbKey{mode: mode, clusterRef: db.ClusterRef, database: dbName}] = struct{}{}
	}

	prevMulti := len(prevStatuses) > 1
	allDone := true
	for _, st := range prevStatuses {
		mode := inferStatusMode(st)
		if mode == previewv1alpha1.PostgresModeShared {
			continue
		}
		if _, keep := desiredSet[dbKey{mode: mode, clusterRef: st.ClusterRef, database: st.Database}]; keep {
			continue
		}

		switch mode {
		case previewv1alpha1.PostgresModeReflink:
			if st.ClusterRef == "" || st.Database == "" {
				continue
			}
			rp := &ReflinkProvisioner{}
			done, err := rp.teardownByNames(ctx, c, preview, st.ClusterRef, st.Name, st.Database, st.Role, prevMulti, opts)
			if err != nil {
				return false, err
			}
			if !done {
				allDone = false
			}
		case previewv1alpha1.PostgresModeSnapshotClone:
			sp := &SnapshotProvisioner{}
			done, err := sp.TeardownDatabase(ctx, c, preview, previewv1alpha1.PostgresDatabaseSpec{
				Name:       st.Name,
				ClusterRef: st.ClusterRef,
			}, prevMulti)
			if err != nil {
				return false, err
			}
			if !done {
				allDone = false
			}
		case previewv1alpha1.PostgresModeEphemeralSchema:
			ep := &EphemeralSchemaProvisioner{}
			if hasDesiredEphemeral {
				// Another ephemeral-schema DB still needs the ephemeral Postgres pod; only remove the stale init job.
				ep.deleteInitJobOnly(ctx, c, preview, st.Name, prevMulti)
			} else {
				done, err := ep.TeardownDatabase(ctx, c, preview, previewv1alpha1.PostgresDatabaseSpec{
					Name:       st.Name,
					ClusterRef: st.ClusterRef,
				}, prevMulti)
				if err != nil {
					return false, err
				}
				if !done {
					allDone = false
				}
			}
		}
	}

	return allDone, nil
}

// SanitizeDBName produces a deterministic, SQL-safe PostgreSQL identifier (<= 63 chars)
// with a short SHA-256 hash suffix when truncating to avoid collisions (P12).
func SanitizeDBName(previewName string) string {
	return sanitizeIdentifier("prev", previewName)
}

// SanitizeMultiDBName produces a collision-safe PostgreSQL database name for a specific logical DB in a preview.
func SanitizeMultiDBName(previewName, dbKey string, multiDB bool) string {
	if !multiDB || dbKey == "" {
		return SanitizeDBName(previewName)
	}
	return sanitizeIdentifier("prev", previewName+"_"+dbKey)
}

// SanitizeRoleName produces a deterministic, collision-safe PostgreSQL role name for a preview DB (P4).
func SanitizeRoleName(previewName, dbKey string, multiDB bool) string {
	raw := previewName
	if multiDB && dbKey != "" {
		raw = previewName + "_" + dbKey
	}
	return sanitizeIdentifier("prev_role", raw)
}

func sanitizeIdentifier(prefix, raw string) string {
	s := strings.ToLower(raw)
	s = strings.ReplaceAll(s, "-", "_")
	s = nonAlnumRegex.ReplaceAllString(s, "_")
	s = strings.Trim(s, "_")
	if s == "" {
		s = "default"
	}
	name := prefix + "_" + s
	if len(name) <= 63 {
		return name
	}
	h := sha256.Sum256([]byte(prefix + "_" + raw))
	hashSuffix := hex.EncodeToString(h[:4]) // 8 hex chars
	maxPrefix := 63 - 1 - len(hashSuffix)   // 54
	return strings.TrimRight(name[:maxPrefix], "_") + "_" + hashSuffix
}

func safeKubeName(parts ...string) string {
	raw := strings.ToLower(strings.Join(parts, "-"))
	re := regexp.MustCompile(`[^a-z0-9-]+`)
	s := strings.Trim(re.ReplaceAllString(raw, "-"), "-")
	if len(s) <= 63 {
		return s
	}
	h := sha256.Sum256([]byte(raw))
	suffix := hex.EncodeToString(h[:4])
	return strings.TrimRight(s[:54], "-") + "-" + suffix
}

func effectiveDBEnvVarName(db previewv1alpha1.PostgresDatabaseSpec) string {
	if db.EnvVarName != "" {
		return db.EnvVarName
	}
	return DefaultEnvVarName
}

func effectiveDBTemplate(db previewv1alpha1.PostgresDatabaseSpec) string {
	if db.TemplateDatabase != "" {
		return db.TemplateDatabase
	}
	return DefaultTemplateDatabase
}

// buildConnectionEnvVars populates primary URL, additional URLs, and optional split env vars (P2).
func buildConnectionEnvVars(db previewv1alpha1.PostgresDatabaseSpec, user, pass, host string, port int, dbName string) (string, map[string]string) {
	connURL := buildPostgresURL(user, pass, host, port, dbName)
	envs := map[string]string{}

	primaryEnv := effectiveDBEnvVarName(db)
	// Always inject URL env var unless SplitEnv is configured and EnvVarName was explicitly omitted?
	// Keeping DATABASE_URL injected when EnvVarName is set OR when SplitEnv is nil ensures backwards compat.
	if db.EnvVarName != "" || db.SplitEnv == nil {
		envs[primaryEnv] = connURL
	}
	for _, extra := range db.EnvVarNames {
		if extra != "" {
			envs[extra] = connURL
		}
	}
	if db.SplitEnv != nil {
		if db.SplitEnv.HostEnv != "" {
			envs[db.SplitEnv.HostEnv] = host
		}
		if db.SplitEnv.PortEnv != "" {
			envs[db.SplitEnv.PortEnv] = strconv.Itoa(port)
		}
		if db.SplitEnv.UserEnv != "" {
			envs[db.SplitEnv.UserEnv] = user
		}
		if db.SplitEnv.PasswordEnv != "" {
			envs[db.SplitEnv.PasswordEnv] = pass
		}
		if db.SplitEnv.DatabaseEnv != "" {
			envs[db.SplitEnv.DatabaseEnv] = dbName
		}
	}
	return connURL, envs
}

// resolveAdminCredentials looks up CNPG admin credentials (<clusterRef>-superuser first, then <clusterRef>-app)
// for administrative DDL jobs (CREATE DATABASE / CREATE ROLE / DROP DATABASE).
func resolveAdminCredentials(ctx context.Context, c client.Client, namespace, clusterRef string) (username, password, secretName string, err error) {
	return resolveCredentialsOrder(ctx, c, namespace, []string{
		clusterRef + "-superuser",
		clusterRef + "-app",
	})
}

// resolveAppCredentials prefers least-privilege CNPG application credentials (<clusterRef>-app)
// before falling back to <clusterRef>-superuser (P4).
func resolveAppCredentials(ctx context.Context, c client.Client, namespace, clusterRef string) (username, password, secretName string, err error) {
	return resolveCredentialsOrder(ctx, c, namespace, []string{
		clusterRef + "-app",
		clusterRef + "-superuser",
	})
}

func resolveCredentialsOrder(ctx context.Context, c client.Client, namespace string, candidates []string) (username, password, secretName string, err error) {
	for _, name := range candidates {
		sec := &corev1.Secret{}
		if getErr := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, sec); getErr == nil {
			user := string(sec.Data["username"])
			if user == "" {
				user = string(sec.Data["user"])
			}
			if user == "" {
				user = "postgres"
			}
			pass := string(sec.Data["password"])
			return user, pass, name, nil
		} else if !apierrors.IsNotFound(getErr) {
			return "", "", "", getErr
		}
	}
	return "postgres", "", "", nil
}

func generateRandomPassword(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func setOwnerRefIfSameNamespace(preview *previewv1alpha1.PreviewEnvironment, obj metav1.Object, scheme *runtime.Scheme) {
	if preview == nil || obj == nil || scheme == nil {
		return
	}
	if preview.Namespace != obj.GetNamespace() {
		return
	}
	_ = controllerutil.SetControllerReference(preview, obj, scheme)
}

func buildPostgresURL(username, password, host string, port int, dbName string) string {
	u := &url.URL{
		Scheme: "postgresql",
		Host:   fmt.Sprintf("%s:%d", host, port),
		Path:   "/" + dbName,
	}
	if password != "" {
		u.User = url.UserPassword(username, password)
	} else if username != "" {
		u.User = url.User(username)
	}
	return u.String()
}

// SharedProvisioner connects the preview directly to the baseline staging database without branching.
type SharedProvisioner struct{}

func (p *SharedProvisioner) Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error) {
	dbs := preview.Spec.Postgres.EffectiveDatabases()
	if len(dbs) == 0 {
		return Result{}, fmt.Errorf("postgres is not enabled")
	}
	return p.ProvisionDatabase(ctx, c, preview, dbs[0], false, Options{})
}

func (p *SharedProvisioner) Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error) {
	return true, nil
}

func (p *SharedProvisioner) ProvisionDatabase(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, db previewv1alpha1.PostgresDatabaseSpec, _ bool, _ Options) (Result, error) {
	dbName := effectiveDBTemplate(db)
	user, pass, _, err := resolveAppCredentials(ctx, c, preview.Spec.BaseNamespace, db.ClusterRef)
	if err != nil {
		return Result{}, err
	}
	host := fmt.Sprintf("%s-rw.%s.svc", db.ClusterRef, preview.Spec.BaseNamespace)
	connURL, envs := buildConnectionEnvVars(db, user, pass, host, 5432, dbName)
	return Result{
		Ready:         true,
		LogicalName:   db.Name,
		Mode:          previewv1alpha1.PostgresModeShared,
		ClusterRef:    db.ClusterRef,
		DatabaseName:  dbName,
		RoleName:      user,
		CopyMethod:    "shared",
		ConnectionURL: connURL,
		EnvVarName:    effectiveDBEnvVarName(db),
		EnvVars:       envs,
		Services:      append([]string(nil), db.Services...),
		Message:       "Connected to shared baseline Postgres cluster",
	}, nil
}

func (p *SharedProvisioner) TeardownDatabase(_ context.Context, _ client.Client, _ *previewv1alpha1.PreviewEnvironment, _ previewv1alpha1.PostgresDatabaseSpec, _ bool) (bool, error) {
	return true, nil
}
