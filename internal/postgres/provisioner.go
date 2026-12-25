package postgres

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
)

const (
	DefaultTemplateDatabase = "staging"
	DefaultEnvVarName       = "DATABASE_URL"
	DefaultPostgresImage    = "postgres:18-alpine"
)

var nonAlnumRegex = regexp.MustCompile(`[^a-z0-9_]+`)

// Result represents the current state of Postgres provisioning for a PreviewEnvironment.
type Result struct {
	Ready         bool
	DatabaseName  string
	ConnectionURL string
	EnvVarName    string
	Message       string
}

// Provisioner manages database isolation lifecycle for a PreviewEnvironment.
type Provisioner interface {
	Provision(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (Result, error)
	Teardown(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) (bool, error)
}

// NewProvisioner returns the appropriate Provisioner for the given PostgresMode.
func NewProvisioner(mode previewv1alpha1.PostgresMode) Provisioner {
	switch mode {
	case previewv1alpha1.PostgresModeSnapshotClone:
		return &SnapshotProvisioner{}
	case previewv1alpha1.PostgresModeShared:
		return &SharedProvisioner{}
	default:
		return &ReflinkProvisioner{}
	}
}

// SanitizeDBName produces a deterministic, SQL-safe PostgreSQL database name for a preview.
func SanitizeDBName(previewName string) string {
	s := strings.ToLower(previewName)
	s = strings.ReplaceAll(s, "-", "_")
	s = nonAlnumRegex.ReplaceAllString(s, "_")
	s = strings.Trim(s, "_")
	if s == "" {
		s = "default"
	}
	name := "prev_" + s
	if len(name) > 63 {
		name = name[:63]
	}
	return name
}

func effectiveEnvVarName(spec *previewv1alpha1.PostgresSpec) string {
	if spec != nil && spec.EnvVarName != "" {
		return spec.EnvVarName
	}
	return DefaultEnvVarName
}

func effectiveTemplateDB(spec *previewv1alpha1.PostgresSpec) string {
	if spec != nil && spec.TemplateDatabase != "" {
		return spec.TemplateDatabase
	}
	return DefaultTemplateDatabase
}

// resolveClusterCredentials looks up CNPG-managed credentials (<clusterRef>-superuser or <clusterRef>-app).
func resolveClusterCredentials(ctx context.Context, c client.Client, namespace, clusterRef string) (username, password, secretName string, err error) {
	candidates := []string{
		clusterRef + "-superuser",
		clusterRef + "-app",
	}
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
	pg := preview.Spec.Postgres
	dbName := effectiveTemplateDB(pg)
	user, pass, _, err := resolveClusterCredentials(ctx, c, preview.Spec.BaseNamespace, pg.ClusterRef)
	if err != nil {
		return Result{}, err
	}
	host := fmt.Sprintf("%s-rw.%s.svc", pg.ClusterRef, preview.Spec.BaseNamespace)
	return Result{
		Ready:         true,
		DatabaseName:  dbName,
		ConnectionURL: buildPostgresURL(user, pass, host, 5432, dbName),
		EnvVarName:    effectiveEnvVarName(pg),
		Message:       "Connected to shared baseline Postgres cluster",
	}, nil
}

func (p *SharedProvisioner) Teardown(_ context.Context, _ client.Client, _ *previewv1alpha1.PreviewEnvironment) (bool, error) {
	return true, nil
}
