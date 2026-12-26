package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

// DeepCopyInto copies the receiver, writing into out.
func (in *ConfigMapOverride) DeepCopyInto(out *ConfigMapOverride) {
	*out = *in
	if in.Data != nil {
		in, out := &in.Data, &out.Data
		*out = make(map[string]string, len(*in))
		for key, val := range *in {
			(*out)[key] = val
		}
	}
	if in.RemoveKeys != nil {
		in, out := &in.RemoveKeys, &out.RemoveKeys
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new ConfigMapOverride.
func (in *ConfigMapOverride) DeepCopy() *ConfigMapOverride {
	if in == nil {
		return nil
	}
	out := new(ConfigMapOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ContainerOverride) DeepCopyInto(out *ContainerOverride) {
	*out = *in
	if in.EnvOverrides != nil {
		in, out := &in.EnvOverrides, &out.EnvOverrides
		*out = make([]EnvVarOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new ContainerOverride.
func (in *ContainerOverride) DeepCopy() *ContainerOverride {
	if in == nil {
		return nil
	}
	out := new(ContainerOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *EnvVarOverride) DeepCopyInto(out *EnvVarOverride) {
	*out = *in
	if in.ValueFrom != nil {
		in, out := &in.ValueFrom, &out.ValueFrom
		*out = new(corev1.EnvVarSource)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new EnvVarOverride.
func (in *EnvVarOverride) DeepCopy() *EnvVarOverride {
	if in == nil {
		return nil
	}
	out := new(EnvVarOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *HookJobSpec) DeepCopyInto(out *HookJobSpec) {
	*out = *in
	if in.Command != nil {
		in, out := &in.Command, &out.Command
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Args != nil {
		in, out := &in.Args, &out.Args
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Env != nil {
		in, out := &in.Env, &out.Env
		*out = make([]EnvVarOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.EnvFrom != nil {
		in, out := &in.EnvFrom, &out.EnvFrom
		*out = make([]corev1.EnvFromSource, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.TimeoutSeconds != nil {
		in, out := &in.TimeoutSeconds, &out.TimeoutSeconds
		*out = new(int64)
		**out = **in
	}
	if in.BackoffLimit != nil {
		in, out := &in.BackoffLimit, &out.BackoffLimit
		*out = new(int32)
		**out = **in
	}
}

// DeepCopy creates a new HookJobSpec.
func (in *HookJobSpec) DeepCopy() *HookJobSpec {
	if in == nil {
		return nil
	}
	out := new(HookJobSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *HooksSpec) DeepCopyInto(out *HooksSpec) {
	*out = *in
	if in.PreProvision != nil {
		in, out := &in.PreProvision, &out.PreProvision
		*out = make([]HookJobSpec, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.PostTeardown != nil {
		in, out := &in.PostTeardown, &out.PostTeardown
		*out = make([]HookJobSpec, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new HooksSpec.
func (in *HooksSpec) DeepCopy() *HooksSpec {
	if in == nil {
		return nil
	}
	out := new(HooksSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PVCVolumeOverride) DeepCopyInto(out *PVCVolumeOverride) {
	*out = *in
	if in.StorageClassName != nil {
		in, out := &in.StorageClassName, &out.StorageClassName
		*out = new(string)
		**out = **in
	}
	if in.AccessModes != nil {
		in, out := &in.AccessModes, &out.AccessModes
		*out = make([]corev1.PersistentVolumeAccessMode, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new PVCVolumeOverride.
func (in *PVCVolumeOverride) DeepCopy() *PVCVolumeOverride {
	if in == nil {
		return nil
	}
	out := new(PVCVolumeOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PostgresDatabaseSpec) DeepCopyInto(out *PostgresDatabaseSpec) {
	*out = *in
	if in.AutoLatestSnapshot != nil {
		in, out := &in.AutoLatestSnapshot, &out.AutoLatestSnapshot
		*out = new(bool)
		**out = **in
	}
	if in.TerminateTemplateConnections != nil {
		in, out := &in.TerminateTemplateConnections, &out.TerminateTemplateConnections
		*out = new(bool)
		**out = **in
	}
	if in.SeedTables != nil {
		in, out := &in.SeedTables, &out.SeedTables
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.MigrationTables != nil {
		in, out := &in.MigrationTables, &out.MigrationTables
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.EnvVarNames != nil {
		in, out := &in.EnvVarNames, &out.EnvVarNames
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.SplitEnv != nil {
		in, out := &in.SplitEnv, &out.SplitEnv
		*out = new(PostgresSplitEnvSpec)
		**out = **in
	}
	if in.Services != nil {
		in, out := &in.Services, &out.Services
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new PostgresDatabaseSpec.
func (in *PostgresDatabaseSpec) DeepCopy() *PostgresDatabaseSpec {
	if in == nil {
		return nil
	}
	out := new(PostgresDatabaseSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PostgresDatabaseStatus) DeepCopyInto(out *PostgresDatabaseStatus) {
	*out = *in
}

// DeepCopy creates a new PostgresDatabaseStatus.
func (in *PostgresDatabaseStatus) DeepCopy() *PostgresDatabaseStatus {
	if in == nil {
		return nil
	}
	out := new(PostgresDatabaseStatus)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PostgresSpec) DeepCopyInto(out *PostgresSpec) {
	*out = *in
	if in.Enabled != nil {
		in, out := &in.Enabled, &out.Enabled
		*out = new(bool)
		**out = **in
	}
	if in.SeedTables != nil {
		in, out := &in.SeedTables, &out.SeedTables
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.MigrationTables != nil {
		in, out := &in.MigrationTables, &out.MigrationTables
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.EnvVarNames != nil {
		in, out := &in.EnvVarNames, &out.EnvVarNames
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.SplitEnv != nil {
		in, out := &in.SplitEnv, &out.SplitEnv
		*out = new(PostgresSplitEnvSpec)
		**out = **in
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
	if in.SeedTables != nil {
		in, out := &in.SeedTables, &out.SeedTables
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.MigrationTables != nil {
		in, out := &in.MigrationTables, &out.MigrationTables
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Databases != nil {
		in, out := &in.Databases, &out.Databases
		*out = make([]PostgresDatabaseSpec, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new PostgresSpec.
func (in *PostgresSpec) DeepCopy() *PostgresSpec {
	if in == nil {
		return nil
	}
	out := new(PostgresSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PostgresSplitEnvSpec) DeepCopyInto(out *PostgresSplitEnvSpec) {
	*out = *in
}

// DeepCopy creates a new PostgresSplitEnvSpec.
func (in *PostgresSplitEnvSpec) DeepCopy() *PostgresSplitEnvSpec {
	if in == nil {
		return nil
	}
	out := new(PostgresSplitEnvSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PreviewCondition) DeepCopyInto(out *PreviewCondition) {
	*out = *in
	in.LastTransitionTime.DeepCopyInto(&out.LastTransitionTime)
}

// DeepCopy creates a new PreviewCondition.
func (in *PreviewCondition) DeepCopy() *PreviewCondition {
	if in == nil {
		return nil
	}
	out := new(PreviewCondition)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PreviewEnvironment) DeepCopyInto(out *PreviewEnvironment) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	in.Status.DeepCopyInto(&out.Status)
}

// DeepCopy creates a new PreviewEnvironment.
func (in *PreviewEnvironment) DeepCopy() *PreviewEnvironment {
	if in == nil {
		return nil
	}
	out := new(PreviewEnvironment)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *PreviewEnvironment) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PreviewEnvironmentList) DeepCopyInto(out *PreviewEnvironmentList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		in, out := &in.Items, &out.Items
		*out = make([]PreviewEnvironment, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new PreviewEnvironmentList.
func (in *PreviewEnvironmentList) DeepCopy() *PreviewEnvironmentList {
	if in == nil {
		return nil
	}
	out := new(PreviewEnvironmentList)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *PreviewEnvironmentList) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PreviewEnvironmentSpec) DeepCopyInto(out *PreviewEnvironmentSpec) {
	*out = *in
	if in.Services != nil {
		in, out := &in.Services, &out.Services
		*out = make([]ServiceOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Routing != nil {
		in, out := &in.Routing, &out.Routing
		*out = new(RoutingSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.Postgres != nil {
		in, out := &in.Postgres, &out.Postgres
		*out = new(PostgresSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.Redis != nil {
		in, out := &in.Redis, &out.Redis
		*out = new(RedisSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.EphemeralServices != nil {
		in, out := &in.EphemeralServices, &out.EphemeralServices
		*out = make([]EphemeralServiceSpec, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.ExternalSecrets != nil {
		in, out := &in.ExternalSecrets, &out.ExternalSecrets
		*out = new(ExternalSecretsSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.EnvOverrides != nil {
		in, out := &in.EnvOverrides, &out.EnvOverrides
		*out = make([]EnvVarOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.VolumeOverrides != nil {
		in, out := &in.VolumeOverrides, &out.VolumeOverrides
		*out = make([]VolumeOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.ConfigMapOverrides != nil {
		in, out := &in.ConfigMapOverrides, &out.ConfigMapOverrides
		*out = make([]ConfigMapOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.SecretOverrides != nil {
		in, out := &in.SecretOverrides, &out.SecretOverrides
		*out = make([]SecretOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
	if in.CloneNetworkPolicies != nil {
		in, out := &in.CloneNetworkPolicies, &out.CloneNetworkPolicies
		*out = new(bool)
		**out = **in
	}
	if in.ExcludePodAnnotations != nil {
		in, out := &in.ExcludePodAnnotations, &out.ExcludePodAnnotations
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Hooks != nil {
		in, out := &in.Hooks, &out.Hooks
		*out = new(HooksSpec)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new PreviewEnvironmentSpec.
func (in *PreviewEnvironmentSpec) DeepCopy() *PreviewEnvironmentSpec {
	if in == nil {
		return nil
	}
	out := new(PreviewEnvironmentSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *PreviewEnvironmentStatus) DeepCopyInto(out *PreviewEnvironmentStatus) {
	*out = *in
	if in.PostgresDatabases != nil {
		in, out := &in.PostgresDatabases, &out.PostgresDatabases
		*out = make([]PostgresDatabaseStatus, len(*in))
		copy(*out, *in)
	}
	if in.RedisDbIndex != nil {
		in, out := &in.RedisDbIndex, &out.RedisDbIndex
		*out = new(int32)
		**out = **in
	}
	if in.EphemeralServices != nil {
		in, out := &in.EphemeralServices, &out.EphemeralServices
		*out = make([]EphemeralServiceStatus, len(*in))
		copy(*out, *in)
	}
	if in.ExternalSecrets != nil {
		in, out := &in.ExternalSecrets, &out.ExternalSecrets
		*out = new(ExternalSecretsStatus)
		(*in).DeepCopyInto(*out)
	}
	if in.LastDeployedAt != nil {
		in, out := &in.LastDeployedAt, &out.LastDeployedAt
		*out = new(metav1.Time)
		(*in).DeepCopyInto(*out)
	}
	if in.LastActiveAt != nil {
		in, out := &in.LastActiveAt, &out.LastActiveAt
		*out = new(metav1.Time)
		(*in).DeepCopyInto(*out)
	}
	if in.HookOutputKeys != nil {
		in, out := &in.HookOutputKeys, &out.HookOutputKeys
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.CompletedHooks != nil {
		in, out := &in.CompletedHooks, &out.CompletedHooks
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.RegisteredTeardownHooks != nil {
		in, out := &in.RegisteredTeardownHooks, &out.RegisteredTeardownHooks
		*out = make([]RegisteredTeardownHook, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Services != nil {
		in, out := &in.Services, &out.Services
		*out = make([]ServiceStatus, len(*in))
		copy(*out, *in)
	}
	if in.Conditions != nil {
		in, out := &in.Conditions, &out.Conditions
		*out = make([]PreviewCondition, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopyInto copies the receiver, writing into out.
func (in *RegisteredTeardownHook) DeepCopyInto(out *RegisteredTeardownHook) {
	*out = *in
	in.Hook.DeepCopyInto(&out.Hook)
	if in.PVCEnvVars != nil {
		in, out := &in.PVCEnvVars, &out.PVCEnvVars
		*out = make(map[string]string, len(*in))
		for key, val := range *in {
			(*out)[key] = val
		}
	}
}

// DeepCopy creates a new RegisteredTeardownHook.
func (in *RegisteredTeardownHook) DeepCopy() *RegisteredTeardownHook {
	if in == nil {
		return nil
	}
	out := new(RegisteredTeardownHook)
	in.DeepCopyInto(out)
	return out
}

// DeepCopy creates a new PreviewEnvironmentStatus.
func (in *PreviewEnvironmentStatus) DeepCopy() *PreviewEnvironmentStatus {
	if in == nil {
		return nil
	}
	out := new(PreviewEnvironmentStatus)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *RedisSpec) DeepCopyInto(out *RedisSpec) {
	*out = *in
	if in.Enabled != nil {
		in, out := &in.Enabled, &out.Enabled
		*out = new(bool)
		**out = **in
	}
	if in.EnvVarNames != nil {
		in, out := &in.EnvVarNames, &out.EnvVarNames
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.AuthSecretRef != nil {
		in, out := &in.AuthSecretRef, &out.AuthSecretRef
		*out = new(corev1.LocalObjectReference)
		**out = **in
	}
	if in.Auth != nil {
		in, out := &in.Auth, &out.Auth
		*out = new(bool)
		**out = **in
	}
	if in.NetworkPolicy != nil {
		in, out := &in.NetworkPolicy, &out.NetworkPolicy
		*out = new(bool)
		**out = **in
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
	if in.ExtraArgs != nil {
		in, out := &in.ExtraArgs, &out.ExtraArgs
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new RedisSpec.
func (in *RedisSpec) DeepCopy() *RedisSpec {
	if in == nil {
		return nil
	}
	out := new(RedisSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *RoutingSpec) DeepCopyInto(out *RoutingSpec) {
	*out = *in
	if in.RandomHeaderValue != nil {
		in, out := &in.RandomHeaderValue, &out.RandomHeaderValue
		*out = new(bool)
		**out = **in
	}
	if in.ExtraHTTPRouteRefs != nil {
		in, out := &in.ExtraHTTPRouteRefs, &out.ExtraHTTPRouteRefs
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.UnifiedSubdomain != nil {
		in, out := &in.UnifiedSubdomain, &out.UnifiedSubdomain
		*out = new(bool)
		**out = **in
	}
	if in.HTTPRouteOverrides != nil {
		in, out := &in.HTTPRouteOverrides, &out.HTTPRouteOverrides
		*out = make([]HTTPRouteOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new RoutingSpec.
func (in *RoutingSpec) DeepCopy() *RoutingSpec {
	if in == nil {
		return nil
	}
	out := new(RoutingSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceOverride) DeepCopyInto(out *ServiceOverride) {
	*out = *in
	if in.Containers != nil {
		in, out := &in.Containers, &out.Containers
		*out = make([]ContainerOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.UpdateInitContainers != nil {
		in, out := &in.UpdateInitContainers, &out.UpdateInitContainers
		*out = new(bool)
		**out = **in
	}
	if in.EnvOverrides != nil {
		in, out := &in.EnvOverrides, &out.EnvOverrides
		*out = make([]EnvVarOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.VolumeOverrides != nil {
		in, out := &in.VolumeOverrides, &out.VolumeOverrides
		*out = make([]VolumeOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.ConfigMapOverrides != nil {
		in, out := &in.ConfigMapOverrides, &out.ConfigMapOverrides
		*out = make([]ConfigMapOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.SecretOverrides != nil {
		in, out := &in.SecretOverrides, &out.SecretOverrides
		*out = make([]SecretOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
	if in.Manifest != nil {
		in, out := &in.Manifest, &out.Manifest
		*out = new(ServiceManifestOverride)
		(*in).DeepCopyInto(*out)
	}
	if in.Dev != nil {
		in, out := &in.Dev, &out.Dev
		*out = new(ServiceDevSpec)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new ServiceOverride.
func (in *ServiceOverride) DeepCopy() *ServiceOverride {
	if in == nil {
		return nil
	}
	out := new(ServiceOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceStatus) DeepCopyInto(out *ServiceStatus) {
	*out = *in
	if in.DevPorts != nil {
		in, out := &in.DevPorts, &out.DevPorts
		*out = make([]int32, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new ServiceStatus.
func (in *ServiceStatus) DeepCopy() *ServiceStatus {
	if in == nil {
		return nil
	}
	out := new(ServiceStatus)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *VolumeOverride) DeepCopyInto(out *VolumeOverride) {
	*out = *in
	if in.EmptyDir != nil {
		in, out := &in.EmptyDir, &out.EmptyDir
		*out = new(corev1.EmptyDirVolumeSource)
		(*in).DeepCopyInto(*out)
	}
	if in.PVC != nil {
		in, out := &in.PVC, &out.PVC
		*out = new(PVCVolumeOverride)
		(*in).DeepCopyInto(*out)
	}
	if in.VolumeSource != nil {
		in, out := &in.VolumeSource, &out.VolumeSource
		*out = new(corev1.VolumeSource)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new VolumeOverride.
func (in *VolumeOverride) DeepCopy() *VolumeOverride {
	if in == nil {
		return nil
	}
	out := new(VolumeOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *KladosPolicySpec) DeepCopyInto(out *KladosPolicySpec) {
	*out = *in
	if in.AllowedImageRegistries != nil {
		in, out := &in.AllowedImageRegistries, &out.AllowedImageRegistries
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.AllowedServices != nil {
		in, out := &in.AllowedServices, &out.AllowedServices
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.DeniedServices != nil {
		in, out := &in.DeniedServices, &out.DeniedServices
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.AllowCrossNamespace != nil {
		in, out := &in.AllowCrossNamespace, &out.AllowCrossNamespace
		*out = new(bool)
		**out = **in
	}
	if in.AllowedPostgresModes != nil {
		in, out := &in.AllowedPostgresModes, &out.AllowedPostgresModes
		*out = make([]PostgresMode, len(*in))
		copy(*out, *in)
	}
	if in.AllowDevMode != nil {
		in, out := &in.AllowDevMode, &out.AllowDevMode
		*out = new(bool)
		**out = **in
	}
	if in.RedactDevEnvKeys != nil {
		in, out := &in.RedactDevEnvKeys, &out.RedactDevEnvKeys
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new KladosPolicySpec.
func (in *KladosPolicySpec) DeepCopy() *KladosPolicySpec {
	if in == nil {
		return nil
	}
	out := new(KladosPolicySpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *KladosPolicy) DeepCopyInto(out *KladosPolicy) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
}

// DeepCopy creates a new KladosPolicy.
func (in *KladosPolicy) DeepCopy() *KladosPolicy {
	if in == nil {
		return nil
	}
	out := new(KladosPolicy)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *KladosPolicy) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *KladosPolicyList) DeepCopyInto(out *KladosPolicyList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		in, out := &in.Items, &out.Items
		*out = make([]KladosPolicy, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new KladosPolicyList.
func (in *KladosPolicyList) DeepCopy() *KladosPolicyList {
	if in == nil {
		return nil
	}
	out := new(KladosPolicyList)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *KladosPolicyList) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *KladosClusterPolicy) DeepCopyInto(out *KladosClusterPolicy) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
}

// DeepCopy creates a new KladosClusterPolicy.
func (in *KladosClusterPolicy) DeepCopy() *KladosClusterPolicy {
	if in == nil {
		return nil
	}
	out := new(KladosClusterPolicy)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *KladosClusterPolicy) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *KladosClusterPolicyList) DeepCopyInto(out *KladosClusterPolicyList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		in, out := &in.Items, &out.Items
		*out = make([]KladosClusterPolicy, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new KladosClusterPolicyList.
func (in *KladosClusterPolicyList) DeepCopy() *KladosClusterPolicyList {
	if in == nil {
		return nil
	}
	out := new(KladosClusterPolicyList)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *KladosClusterPolicyList) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceProfileWorkload) DeepCopyInto(out *ServiceProfileWorkload) {
	*out = *in
	if in.Containers != nil {
		in, out := &in.Containers, &out.Containers
		*out = make([]ContainerOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.UpdateInitContainers != nil {
		in, out := &in.UpdateInitContainers, &out.UpdateInitContainers
		*out = new(bool)
		**out = **in
	}
	if in.EnvOverrides != nil {
		in, out := &in.EnvOverrides, &out.EnvOverrides
		*out = make([]EnvVarOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.VolumeOverrides != nil {
		in, out := &in.VolumeOverrides, &out.VolumeOverrides
		*out = make([]VolumeOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.ConfigMapOverrides != nil {
		in, out := &in.ConfigMapOverrides, &out.ConfigMapOverrides
		*out = make([]ConfigMapOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.SecretOverrides != nil {
		in, out := &in.SecretOverrides, &out.SecretOverrides
		*out = make([]SecretOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
	if in.Dev != nil {
		in, out := &in.Dev, &out.Dev
		*out = new(ServiceDevSpec)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new ServiceProfileWorkload.
func (in *ServiceProfileWorkload) DeepCopy() *ServiceProfileWorkload {
	if in == nil {
		return nil
	}
	out := new(ServiceProfileWorkload)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceProfileSpec) DeepCopyInto(out *ServiceProfileSpec) {
	*out = *in
	if in.Cloneable != nil {
		in, out := &in.Cloneable, &out.Cloneable
		*out = new(bool)
		**out = **in
	}
	if in.LockOverrides != nil {
		in, out := &in.LockOverrides, &out.LockOverrides
		*out = new(bool)
		**out = **in
	}
	if in.AllowedImageRegistries != nil {
		in, out := &in.AllowedImageRegistries, &out.AllowedImageRegistries
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Workloads != nil {
		in, out := &in.Workloads, &out.Workloads
		*out = make([]ServiceProfileWorkload, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Postgres != nil {
		in, out := &in.Postgres, &out.Postgres
		*out = new(PostgresSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.Redis != nil {
		in, out := &in.Redis, &out.Redis
		*out = new(RedisSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.EphemeralServices != nil {
		in, out := &in.EphemeralServices, &out.EphemeralServices
		*out = make([]EphemeralServiceSpec, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.ExternalSecrets != nil {
		in, out := &in.ExternalSecrets, &out.ExternalSecrets
		*out = new(ExternalSecretsSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.Hooks != nil {
		in, out := &in.Hooks, &out.Hooks
		*out = new(HooksSpec)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new ServiceProfileSpec.
func (in *ServiceProfileSpec) DeepCopy() *ServiceProfileSpec {
	if in == nil {
		return nil
	}
	out := new(ServiceProfileSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceProfile) DeepCopyInto(out *ServiceProfile) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
}

// DeepCopy creates a new ServiceProfile.
func (in *ServiceProfile) DeepCopy() *ServiceProfile {
	if in == nil {
		return nil
	}
	out := new(ServiceProfile)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *ServiceProfile) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceProfileList) DeepCopyInto(out *ServiceProfileList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		in, out := &in.Items, &out.Items
		*out = make([]ServiceProfile, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new ServiceProfileList.
func (in *ServiceProfileList) DeepCopy() *ServiceProfileList {
	if in == nil {
		return nil
	}
	out := new(ServiceProfileList)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject implements runtime.Object.
func (in *ServiceProfileList) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver, writing into out.
func (in *EphemeralServicePort) DeepCopyInto(out *EphemeralServicePort) {
	*out = *in
}

// DeepCopy creates a new EphemeralServicePort.
func (in *EphemeralServicePort) DeepCopy() *EphemeralServicePort {
	if in == nil {
		return nil
	}
	out := new(EphemeralServicePort)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *EphemeralServiceSpec) DeepCopyInto(out *EphemeralServiceSpec) {
	*out = *in
	if in.Command != nil {
		in, out := &in.Command, &out.Command
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Args != nil {
		in, out := &in.Args, &out.Args
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.ExtraPorts != nil {
		in, out := &in.ExtraPorts, &out.ExtraPorts
		*out = make([]EphemeralServicePort, len(*in))
		copy(*out, *in)
	}
	if in.Env != nil {
		in, out := &in.Env, &out.Env
		*out = make([]EnvVarOverride, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.GeneratedSecrets != nil {
		in, out := &in.GeneratedSecrets, &out.GeneratedSecrets
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.ConfigFiles != nil {
		in, out := &in.ConfigFiles, &out.ConfigFiles
		*out = make(map[string]string, len(*in))
		for key, val := range *in {
			(*out)[key] = val
		}
	}
	if in.InjectEnv != nil {
		in, out := &in.InjectEnv, &out.InjectEnv
		*out = make(map[string]string, len(*in))
		for key, val := range *in {
			(*out)[key] = val
		}
	}
	if in.Services != nil {
		in, out := &in.Services, &out.Services
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
	if in.NetworkPolicy != nil {
		in, out := &in.NetworkPolicy, &out.NetworkPolicy
		*out = new(bool)
		**out = **in
	}
	if in.AllowedNamespaces != nil {
		in, out := &in.AllowedNamespaces, &out.AllowedNamespaces
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.RunAsUser != nil {
		in, out := &in.RunAsUser, &out.RunAsUser
		*out = new(int64)
		**out = **in
	}
}

// DeepCopy creates a new EphemeralServiceSpec.
func (in *EphemeralServiceSpec) DeepCopy() *EphemeralServiceSpec {
	if in == nil {
		return nil
	}
	out := new(EphemeralServiceSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *EphemeralServiceStatus) DeepCopyInto(out *EphemeralServiceStatus) {
	*out = *in
}

// DeepCopy creates a new EphemeralServiceStatus.
func (in *EphemeralServiceStatus) DeepCopy() *EphemeralServiceStatus {
	if in == nil {
		return nil
	}
	out := new(EphemeralServiceStatus)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *SecretOverride) DeepCopyInto(out *SecretOverride) {
	*out = *in
	if in.Data != nil {
		in, out := &in.Data, &out.Data
		*out = make(map[string]string, len(*in))
		for key, val := range *in {
			(*out)[key] = val
		}
	}
}

// DeepCopy creates a new SecretOverride.
func (in *SecretOverride) DeepCopy() *SecretOverride {
	if in == nil {
		return nil
	}
	out := new(SecretOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ESOVaultStoreOverride) DeepCopyInto(out *ESOVaultStoreOverride) {
	*out = *in
}

// DeepCopy creates a new ESOVaultStoreOverride.
func (in *ESOVaultStoreOverride) DeepCopy() *ESOVaultStoreOverride {
	if in == nil {
		return nil
	}
	out := new(ESOVaultStoreOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ExternalSecretsStoreSpec) DeepCopyInto(out *ExternalSecretsStoreSpec) {
	*out = *in
	if in.Vault != nil {
		in, out := &in.Vault, &out.Vault
		*out = new(ESOVaultStoreOverride)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new ExternalSecretsStoreSpec.
func (in *ExternalSecretsStoreSpec) DeepCopy() *ExternalSecretsStoreSpec {
	if in == nil {
		return nil
	}
	out := new(ExternalSecretsStoreSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ExternalSecretsSpec) DeepCopyInto(out *ExternalSecretsSpec) {
	*out = *in
	if in.Enabled != nil {
		in, out := &in.Enabled, &out.Enabled
		*out = new(bool)
		**out = **in
	}
	if in.Store != nil {
		in, out := &in.Store, &out.Store
		*out = new(ExternalSecretsStoreSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.Refs != nil {
		in, out := &in.Refs, &out.Refs
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new ExternalSecretsSpec.
func (in *ExternalSecretsSpec) DeepCopy() *ExternalSecretsSpec {
	if in == nil {
		return nil
	}
	out := new(ExternalSecretsSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ExternalSecretsStatus) DeepCopyInto(out *ExternalSecretsStatus) {
	*out = *in
	if in.ClonedSecrets != nil {
		in, out := &in.ClonedSecrets, &out.ClonedSecrets
		*out = make(map[string]string, len(*in))
		for key, val := range *in {
			(*out)[key] = val
		}
	}
}

// DeepCopy creates a new ExternalSecretsStatus.
func (in *ExternalSecretsStatus) DeepCopy() *ExternalSecretsStatus {
	if in == nil {
		return nil
	}
	out := new(ExternalSecretsStatus)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceManifestSpec) DeepCopyInto(out *ServiceManifestSpec) {
	*out = *in
	if in.Ports != nil {
		in, out := &in.Ports, &out.Ports
		*out = make([]corev1.ServicePort, len(*in))
		copy(*out, *in)
	}
	if in.Headless != nil {
		in, out := &in.Headless, &out.Headless
		*out = new(bool)
		**out = **in
	}
	if in.PublishNotReadyAddresses != nil {
		in, out := &in.PublishNotReadyAddresses, &out.PublishNotReadyAddresses
		*out = new(bool)
		**out = **in
	}
}

// DeepCopy creates a new ServiceManifestSpec.
func (in *ServiceManifestSpec) DeepCopy() *ServiceManifestSpec {
	if in == nil {
		return nil
	}
	out := new(ServiceManifestSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceManifestOverride) DeepCopyInto(out *ServiceManifestOverride) {
	*out = *in
	if in.PodSpecPatch != nil {
		in, out := &in.PodSpecPatch, &out.PodSpecPatch
		*out = new(runtime.RawExtension)
		(*in).DeepCopyInto(*out)
	}
	if in.PodTemplate != nil {
		in, out := &in.PodTemplate, &out.PodTemplate
		*out = new(corev1.PodTemplateSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.PodAnnotations != nil {
		in, out := &in.PodAnnotations, &out.PodAnnotations
		*out = make(map[string]string, len(*in))
		for key, val := range *in {
			(*out)[key] = val
		}
	}
	if in.RemovePodAnnotations != nil {
		in, out := &in.RemovePodAnnotations, &out.RemovePodAnnotations
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Service != nil {
		in, out := &in.Service, &out.Service
		*out = new(ServiceManifestSpec)
		(*in).DeepCopyInto(*out)
	}
	if in.VolumeClaimTemplates != nil {
		in, out := &in.VolumeClaimTemplates, &out.VolumeClaimTemplates
		*out = make([]corev1.PersistentVolumeClaim, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new ServiceManifestOverride.
func (in *ServiceManifestOverride) DeepCopy() *ServiceManifestOverride {
	if in == nil {
		return nil
	}
	out := new(ServiceManifestOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *HTTPRouteOverride) DeepCopyInto(out *HTTPRouteOverride) {
	*out = *in
	if in.ParentRefs != nil {
		in, out := &in.ParentRefs, &out.ParentRefs
		*out = make([]gatewayv1.ParentReference, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Hostnames != nil {
		in, out := &in.Hostnames, &out.Hostnames
		*out = make([]gatewayv1.Hostname, len(*in))
		copy(*out, *in)
	}
	if in.Rules != nil {
		in, out := &in.Rules, &out.Rules
		*out = make([]gatewayv1.HTTPRouteRule, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a new HTTPRouteOverride.
func (in *HTTPRouteOverride) DeepCopy() *HTTPRouteOverride {
	if in == nil {
		return nil
	}
	out := new(HTTPRouteOverride)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *DevForwardSpec) DeepCopyInto(out *DevForwardSpec) {
	*out = *in
}

// DeepCopy creates a new DevForwardSpec.
func (in *DevForwardSpec) DeepCopy() *DevForwardSpec {
	if in == nil {
		return nil
	}
	out := new(DevForwardSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *DevSyncSpec) DeepCopyInto(out *DevSyncSpec) {
	*out = *in
	if in.Command != nil {
		in, out := &in.Command, &out.Command
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.Args != nil {
		in, out := &in.Args, &out.Args
		*out = make([]string, len(*in))
		copy(*out, *in)
	}
	if in.StorageClassName != nil {
		in, out := &in.StorageClassName, &out.StorageClassName
		*out = new(string)
		**out = **in
	}
	if in.DebugPorts != nil {
		in, out := &in.DebugPorts, &out.DebugPorts
		*out = make([]int32, len(*in))
		copy(*out, *in)
	}
}

// DeepCopy creates a new DevSyncSpec.
func (in *DevSyncSpec) DeepCopy() *DevSyncSpec {
	if in == nil {
		return nil
	}
	out := new(DevSyncSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver, writing into out.
func (in *ServiceDevSpec) DeepCopyInto(out *ServiceDevSpec) {
	*out = *in
	if in.Ports != nil {
		in, out := &in.Ports, &out.Ports
		*out = make([]int32, len(*in))
		copy(*out, *in)
	}
	if in.Forwards != nil {
		in, out := &in.Forwards, &out.Forwards
		*out = make([]DevForwardSpec, len(*in))
		copy(*out, *in)
	}
	if in.Sync != nil {
		in, out := &in.Sync, &out.Sync
		*out = new(DevSyncSpec)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy creates a new ServiceDevSpec.
func (in *ServiceDevSpec) DeepCopy() *ServiceDevSpec {
	if in == nil {
		return nil
	}
	out := new(ServiceDevSpec)
	in.DeepCopyInto(out)
	return out
}
