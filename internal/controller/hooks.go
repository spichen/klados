package controller

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/poddefaults"
)

const hookTerminationOutputPath = "/klados/outputs"

func hookOutputSecretName(previewName string) string {
	return safeResourceName("prev", previewName, "hook-outputs")
}

func hookJobName(phase, previewName, hookName string, generation int64, runPolicy string) string {
	if strings.EqualFold(runPolicy, "OnUpdate") && generation > 0 {
		return safeResourceName("prev-hook", phase, previewName, hookName, fmt.Sprintf("g%d", generation))
	}
	return safeResourceName("prev-hook", phase, previewName, hookName)
}

func hookCompletionKey(phase, hookName string, generation int64, runPolicy string) string {
	if strings.EqualFold(runPolicy, "OnUpdate") && generation > 0 {
		return fmt.Sprintf("%s:%s:g%d", phase, hookName, generation)
	}
	return fmt.Sprintf("%s:%s", phase, hookName)
}

// isReservedHookEnv identifies Klados-managed hook environment variables that neither
// callers nor hook definitions may overwrite or remove (S9).
func isReservedHookEnv(name string) bool {
	switch name {
	case "PREVIEW_ID", "PREVIEW_NAMESPACE", "BASE_NAMESPACE",
		"KLADOS_HOOK_PHASE", "KLADOS_HOOK_NAME",
		"KLADOS_OUTPUT_FILE", "KLADOS_OUTPUT_SECRET":
		return true
	}
	return strings.HasPrefix(name, "KLADOS_PVC_")
}

// reconcileHooks runs a slice of HookJobSpecs sequentially in baseNamespace (X1).
// Completed hooks are recorded in preview.Status.CompletedHooks so Once hooks never re-run
// after Kubernetes ttlSecondsAfterFinished garbage-collects their finished Job (X3).
// extraEnv injects pre-created ephemeral PVC names (KLADOS_PVC_<VOL>) into hook containers (X4).
// profileHookNames identifies hooks sourced from ServiceProfiles so caller envOverrides are never applied to them (S9).
func reconcileHooks(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	defaults *poddefaults.Config,
	preview *previewv1alpha1.PreviewEnvironment,
	phase string,
	hooks []previewv1alpha1.HookJobSpec,
	hasPreviewSecret bool,
	completedHooks []string,
	extraEnv map[string]string,
	profileHookNames map[string]struct{},
) (bool, map[string]string, []string, string, error) {
	if len(hooks) == 0 {
		return true, nil, nil, "", nil
	}
	ns := preview.Spec.BaseNamespace
	collectedOutputs := map[string]string{}
	completedSet := make(map[string]struct{}, len(completedHooks))
	for _, k := range completedHooks {
		completedSet[k] = struct{}{}
	}
	var newlyCompleted []string

	for _, h := range hooks {
		compKey := hookCompletionKey(phase, h.Name, preview.Generation, h.RunPolicy)
		if _, alreadyDone := completedSet[compKey]; alreadyDone {
			// Already recorded as completed in Status.CompletedHooks — never re-run after Job TTL expiry (X3).
			// Best-effort read outputs if the finished Job/Pod is still around.
			if phase == "pre" {
				jobName := hookJobName(phase, preview.Name, h.Name, preview.Generation, h.RunPolicy)
				for k, v := range collectHookJobOutputs(ctx, c, ns, jobName) {
					collectedOutputs[k] = v
				}
			}
			continue
		}

		jobName := hookJobName(phase, preview.Name, h.Name, preview.Generation, h.RunPolicy)
		existing := &batchv1.Job{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
		if apierrors.IsNotFound(err) {
			_, isProfileHook := profileHookNames[phase+":"+h.Name]
			job := buildHookJob(ns, jobName, phase, preview, h, hasPreviewSecret, isProfileHook, extraEnv, defaults, scheme)
			if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				return false, collectedOutputs, newlyCompleted, "", fmt.Errorf("create %s hook job %s: %w", phase, jobName, createErr)
			}
			return false, collectedOutputs, newlyCompleted, fmt.Sprintf("Running %s hook %q (Job %s)", phase, h.Name, jobName), nil
		} else if err != nil {
			return false, collectedOutputs, newlyCompleted, "", err
		}

		if existing.Status.Succeeded > 0 {
			if phase == "pre" {
				out := collectHookJobOutputs(ctx, c, ns, jobName)
				for k, v := range out {
					collectedOutputs[k] = v
				}
			}
			newlyCompleted = append(newlyCompleted, compKey)
			completedSet[compKey] = struct{}{}
			continue
		}

		if isHookJobFailed(existing) {
			if h.ContinueOnFailure {
				newlyCompleted = append(newlyCompleted, compKey)
				completedSet[compKey] = struct{}{}
				continue
			}
			return false, collectedOutputs, newlyCompleted, "", fmt.Errorf("%s hook %q (Job %s) failed", phase, h.Name, jobName)
		}

		return false, collectedOutputs, newlyCompleted, fmt.Sprintf("Waiting for %s hook %q (Job %s) to complete", phase, h.Name, jobName), nil
	}

	// Also merge optional prev-<preview>-hook-outputs Secret (for hooks writing >4KiB outputs directly).
	if phase == "pre" {
		outSec := &corev1.Secret{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: hookOutputSecretName(preview.Name)}, outSec); err == nil {
			for k, v := range outSec.Data {
				collectedOutputs[k] = string(v)
			}
			for k, v := range outSec.StringData {
				collectedOutputs[k] = v
			}
		}
	}

	return true, collectedOutputs, newlyCompleted, fmt.Sprintf("All %d %s hook(s) completed", len(hooks), phase), nil
}

// collectHookJobOutputs reads structured KEY=VALUE or JSON outputs from the succeeded Job pod's
// termination message (written to $KLADOS_OUTPUT_FILE, zero RBAC required in the hook container).
func collectHookJobOutputs(ctx context.Context, c client.Client, ns, jobName string) map[string]string {
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels{"job-name": jobName}); err != nil {
		return nil
	}
	out := map[string]string{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Terminated != nil && cs.State.Terminated.ExitCode == 0 && cs.State.Terminated.Message != "" {
				parsed := parseHookOutputs(cs.State.Terminated.Message)
				for k, v := range parsed {
					out[k] = v
				}
			}
		}
	}
	return out
}

// parseHookOutputs parses either a JSON object ({"KEY":"VALUE"}) or dotenv-style KEY=VALUE lines.
func parseHookOutputs(raw string) map[string]string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "{") {
		var m map[string]string
		if err := json.Unmarshal([]byte(trimmed), &m); err == nil {
			return m
		}
	}
	out := map[string]string{}
	scanner := bufio.NewScanner(strings.NewReader(trimmed))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		kv := strings.SplitN(line, "=", 2)
		if len(kv) != 2 {
			continue
		}
		k := strings.TrimSpace(kv[0])
		v := strings.TrimSpace(kv[1])
		v = strings.Trim(v, `"'`)
		if k != "" {
			out[k] = v
		}
	}
	return out
}

func cleanupHookJobs(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment) error {
	ns := preview.Spec.BaseNamespace
	jobs := &batchv1.JobList{}
	labels := previewEnvLabels(preview.Name)
	labels["klados.io/component"] = "hook"
	if err := c.List(ctx, jobs, client.InNamespace(ns), client.MatchingLabels(labels)); err != nil {
		return err
	}
	bg := metav1.DeletePropagationBackground
	for i := range jobs.Items {
		if err := c.Delete(ctx, &jobs.Items[i], &client.DeleteOptions{PropagationPolicy: &bg}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	if err := c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: hookOutputSecretName(preview.Name)}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func isHookJobFailed(job *batchv1.Job) bool {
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

func buildHookJob(
	ns, jobName, phase string,
	preview *previewv1alpha1.PreviewEnvironment,
	h previewv1alpha1.HookJobSpec,
	hasPreviewSecret bool,
	isProfileHook bool,
	extraEnv map[string]string,
	defaults *poddefaults.Config,
	scheme *runtime.Scheme,
) *batchv1.Job {
	backoff := int32(2)
	if h.BackoffLimit != nil {
		backoff = *h.BackoffLimit
	}
	deadline := int64(300)
	if h.TimeoutSeconds != nil && *h.TimeoutSeconds > 0 {
		deadline = *h.TimeoutSeconds
	}
	ttl := int32(300)

	env := []corev1.EnvVar{
		{Name: "PREVIEW_ID", Value: preview.Name},
		{Name: "PREVIEW_NAMESPACE", Value: preview.Namespace},
		{Name: "BASE_NAMESPACE", Value: preview.Spec.BaseNamespace},
		{Name: "KLADOS_HOOK_PHASE", Value: phase},
		{Name: "KLADOS_HOOK_NAME", Value: h.Name},
		{Name: "KLADOS_OUTPUT_FILE", Value: hookTerminationOutputPath},
		{Name: "KLADOS_OUTPUT_SECRET", Value: hookOutputSecretName(preview.Name)},
	}
	if len(extraEnv) > 0 {
		keys := make([]string, 0, len(extraEnv))
		for k := range extraEnv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			env = applyEnvOverride(env, previewv1alpha1.EnvVarOverride{Name: k, Value: extraEnv[k]})
		}
	}
	// Never apply caller preview.Spec.EnvOverrides to platform hooks sourced from a ServiceProfile,
	// and never allow overriding or removing reserved Klados built-in env vars such as PREVIEW_ID (S9).
	if !isProfileHook {
		for _, ov := range preview.Spec.EnvOverrides {
			if isReservedHookEnv(ov.Name) {
				continue
			}
			env = applyEnvOverride(env, ov)
		}
	}
	for _, ov := range h.Env {
		if isReservedHookEnv(ov.Name) {
			continue
		}
		env = applyEnvOverride(env, ov)
	}

	var envFrom []corev1.EnvFromSource
	if hasPreviewSecret {
		opt := true
		envFrom = append(envFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: preview.SecretName()},
				Optional:             &opt,
			},
		})
	}
	envFrom = append(envFrom, h.EnvFrom...)

	labels := previewEnvLabels(preview.Name)
	labels["klados.io/component"] = "hook"
	labels["klados.io/hook-phase"] = phase
	labels["klados.io/hook-name"] = h.Name

	podSpec := corev1.PodSpec{
		RestartPolicy:      corev1.RestartPolicyNever,
		ServiceAccountName: h.ServiceAccountName,
		Containers: []corev1.Container{
			{
				Name:                     "hook",
				Image:                    h.Image,
				Command:                  append([]string(nil), h.Command...),
				Args:                     append([]string(nil), h.Args...),
				Env:                      env,
				EnvFrom:                  envFrom,
				TerminationMessagePath:   hookTerminationOutputPath,
				TerminationMessagePolicy: corev1.TerminationMessageReadFile,
			},
		},
	}
	defaults.Apply(&podSpec)
	poddefaults.ApplyHelperSecurityDefaults(&podSpec)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: ns,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			ActiveDeadlineSeconds:   &deadline,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       podSpec,
			},
		},
	}
	setOwnerRefIfSameNamespace(preview, job, scheme)
	return job
}
