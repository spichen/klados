package controller

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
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

// profileHookSecretName returns the trusted per-preview Secret mounted into ServiceProfile hooks.
// It contains ONLY Klados-provisioned DB/Redis URLs and outputs from trusted ServiceProfile hooks
// (never outputs from untrusted caller hooks) (S9).
func profileHookSecretName(previewName string) string {
	return safeResourceName("prev", previewName, "profile-secrets")
}

var (
	canonicalDNSLabelRe = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	validK8sLabelValRe  = regexp.MustCompile(`^([A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?)?$`)
)

func hookJobName(phase, previewName, hookName string, generation int64, runPolicy string) string {
	namePart := hookName
	if !canonicalDNSLabelRe.MatchString(hookName) {
		h := sha256.Sum256([]byte(hookName))
		namePart = hookName + "-" + hex.EncodeToString(h[:4])
	}
	if strings.EqualFold(runPolicy, "OnUpdate") && generation > 0 {
		return safeResourceName("prev-hook", phase, previewName, namePart, fmt.Sprintf("g%d", generation))
	}
	return safeResourceName("prev-hook", phase, previewName, namePart)
}

func hookCompletionKey(phase, hookName string, generation int64, runPolicy string) string {
	return hookCompletionKeyForOrigin(phase, hookName, generation, runPolicy, false)
}

func hookCompletionKeyForOrigin(phase, hookName string, generation int64, runPolicy string, isProfile bool) string {
	prefix := phase
	if isProfile {
		prefix = phase + ":profile"
	}
	if strings.EqualFold(runPolicy, "OnUpdate") && generation > 0 {
		return fmt.Sprintf("%s:%s:g%d", prefix, hookName, generation)
	}
	return fmt.Sprintf("%s:%s", prefix, hookName)
}

// isOrphanedProfileHook reports whether a registered postTeardown hook came from a ServiceProfile that
// no longer applies. A caller hook that reuses its name must not replace it or count as it (S10).
func isOrphanedProfileHook(reg previewv1alpha1.RegisteredTeardownHook, profileHookNames map[string]struct{}) bool {
	_, active := profileHookNames["post:"+reg.Hook.Name]
	return reg.FromProfile && !active
}

// mergeRegisteredTeardownHooks records all currently active postTeardown hooks in status while
// preserving previously registered hooks whose services were removed until their teardown completes (L11).
func mergeRegisteredTeardownHooks(
	existing []previewv1alpha1.RegisteredTeardownHook,
	current []previewv1alpha1.HookJobSpec,
	profileHookNames map[string]struct{},
	pvcEnvs map[string]string,
) []previewv1alpha1.RegisteredTeardownHook {
	if len(existing) == 0 && len(current) == 0 {
		return nil
	}
	curByName := make(map[string]previewv1alpha1.HookJobSpec, len(current))
	for _, h := range current {
		curByName[h.Name] = h
	}

	copyPVCEnvs := func(src map[string]string) map[string]string {
		if len(src) == 0 {
			return nil
		}
		cp := make(map[string]string, len(src))
		for k, v := range src {
			cp[k] = v
		}
		return cp
	}

	out := make([]previewv1alpha1.RegisteredTeardownHook, 0, len(existing)+len(current))
	seen := make(map[string]struct{}, len(existing)+len(current))
	for _, reg := range existing {
		seen[reg.Hook.Name] = struct{}{}
		if cur, stillActive := curByName[reg.Hook.Name]; stillActive && !isOrphanedProfileHook(reg, profileHookNames) {
			_, isProf := profileHookNames["post:"+cur.Name]
			mergedPVCs := copyPVCEnvs(reg.PVCEnvVars)
			if len(pvcEnvs) > 0 {
				if mergedPVCs == nil {
					mergedPVCs = make(map[string]string, len(pvcEnvs))
				}
				for k, v := range pvcEnvs {
					mergedPVCs[k] = v
				}
			}
			out = append(out, previewv1alpha1.RegisteredTeardownHook{
				FromProfile: reg.FromProfile || isProf,
				Hook:        *cur.DeepCopy(),
				PVCEnvVars:  mergedPVCs,
			})
		} else {
			out = append(out, *reg.DeepCopy())
		}
	}
	for _, cur := range current {
		if _, ok := seen[cur.Name]; ok {
			continue
		}
		_, isProf := profileHookNames["post:"+cur.Name]
		out = append(out, previewv1alpha1.RegisteredTeardownHook{
			FromProfile: isProf,
			Hook:        *cur.DeepCopy(),
			PVCEnvVars:  copyPVCEnvs(pvcEnvs),
		})
	}
	return out
}

// findStaleTeardownHooks returns registered postTeardown hooks whose service/hook is no longer
// present in the preview's active resolved postTeardown hooks (L11).
func findStaleTeardownHooks(
	registered []previewv1alpha1.RegisteredTeardownHook,
	current []previewv1alpha1.HookJobSpec,
	profileHookNames map[string]struct{},
) []previewv1alpha1.RegisteredTeardownHook {
	if len(registered) == 0 {
		return nil
	}
	curNames := make(map[string]struct{}, len(current))
	for _, h := range current {
		curNames[h.Name] = struct{}{}
	}
	var stale []previewv1alpha1.RegisteredTeardownHook
	for _, reg := range registered {
		if _, active := curNames[reg.Hook.Name]; !active || isOrphanedProfileHook(reg, profileHookNames) {
			stale = append(stale, *reg.DeepCopy())
		}
	}
	return stale
}

func removeRegisteredTeardownHooks(
	registered []previewv1alpha1.RegisteredTeardownHook,
	removeNames map[string]struct{},
) []previewv1alpha1.RegisteredTeardownHook {
	if len(registered) == 0 {
		return nil
	}
	out := make([]previewv1alpha1.RegisteredTeardownHook, 0, len(registered))
	for _, reg := range registered {
		if _, drop := removeNames[reg.Hook.Name]; !drop {
			out = append(out, reg)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func removeCompletedHookKeys(completed []string, dropKeys map[string]struct{}) []string {
	if len(completed) == 0 || len(dropKeys) == 0 {
		return completed
	}
	out := make([]string, 0, len(completed))
	for _, k := range completed {
		if _, drop := dropKeys[k]; !drop {
			out = append(out, k)
		}
	}
	return out
}

// combineDeleteTeardownHooks merges currently resolved postTeardown hooks with any previously
// registered hooks from Status.RegisteredTeardownHooks so full preview deletion never skips
// cleanup for services removed earlier or whose ServiceProfile was deleted (L11).
func combineDeleteTeardownHooks(
	registered []previewv1alpha1.RegisteredTeardownHook,
	current []previewv1alpha1.HookJobSpec,
	profileHookNames map[string]struct{},
	currentPVCEnvs map[string]string,
) ([]previewv1alpha1.HookJobSpec, map[string]struct{}, map[string]string) {
	profNames := make(map[string]struct{}, len(profileHookNames)+len(registered))
	for k := range profileHookNames {
		profNames[k] = struct{}{}
	}
	pvcEnvs := make(map[string]string, len(currentPVCEnvs))
	for _, reg := range registered {
		for k, v := range reg.PVCEnvVars {
			pvcEnvs[k] = v
		}
	}
	for k, v := range currentPVCEnvs {
		pvcEnvs[k] = v
	}

	var hooks []previewv1alpha1.HookJobSpec
	seen := make(map[string]struct{}, len(current)+len(registered))
	orphaned := make(map[string]struct{}, len(registered))
	for _, reg := range registered {
		if isOrphanedProfileHook(reg, profileHookNames) {
			orphaned[reg.Hook.Name] = struct{}{}
		}
	}
	for _, h := range current {
		if _, ok := orphaned[h.Name]; ok {
			continue
		}
		hooks = append(hooks, *h.DeepCopy())
		seen[h.Name] = struct{}{}
	}
	for _, reg := range registered {
		if reg.FromProfile {
			profNames["post:"+reg.Hook.Name] = struct{}{}
		}
		if _, ok := seen[reg.Hook.Name]; !ok {
			hooks = append(hooks, *reg.Hook.DeepCopy())
			seen[reg.Hook.Name] = struct{}{}
		}
	}
	return hooks, profNames, pvcEnvs
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func matchHookCompletionName(rest string, active map[string]struct{}) bool {
	if _, ok := active[rest]; ok {
		return true
	}
	if idx := strings.LastIndex(rest, ":g"); idx > 0 && isAllDigits(rest[idx+2:]) {
		if _, ok := active[rest[:idx]]; ok {
			return true
		}
	}
	return false
}

// isActivePreCompletionKey reports whether a preProvision completion key still matches an active
// hook of the same origin (caller vs profile), supporting colons inside hook names (e.g. "db:seed").
func isActivePreCompletionKey(key string, activeCaller, activeProfile map[string]struct{}) bool {
	if !strings.HasPrefix(key, "pre:") {
		return true
	}
	rest := strings.TrimPrefix(key, "pre:")
	if strings.HasPrefix(rest, "profile:") {
		// Only treat as a caller hook if a caller hook literally starts with "profile:" and matches.
		if matchHookCompletionName(rest, activeCaller) {
			return true
		}
		return matchHookCompletionName(strings.TrimPrefix(rest, "profile:"), activeProfile)
	}
	return matchHookCompletionName(rest, activeCaller)
}

// forgetRemovedPreProvisionHooks drops the completion keys and Jobs of preProvision hooks that no longer
// apply, so they run again if their service is added back (L12) and so caller hooks cannot suppress
// same-named ServiceProfile hooks added later (S10).
func forgetRemovedPreProvisionHooks(
	ctx context.Context,
	c client.Client,
	preview *previewv1alpha1.PreviewEnvironment,
	current []previewv1alpha1.HookJobSpec,
	profileHookNames map[string]struct{},
) error {
	activeCaller := make(map[string]struct{}, len(current))
	activeProfile := make(map[string]struct{}, len(current))
	for _, h := range current {
		if _, isProf := profileHookNames["pre:"+h.Name]; isProf {
			activeProfile[h.Name] = struct{}{}
		} else {
			activeCaller[h.Name] = struct{}{}
		}
	}
	kept := make([]string, 0, len(preview.Status.CompletedHooks))
	for _, key := range preview.Status.CompletedHooks {
		if !isActivePreCompletionKey(key, activeCaller, activeProfile) {
			continue
		}
		kept = append(kept, key)
	}
	preview.Status.CompletedHooks = kept

	jobs := &batchv1.JobList{}
	labels := previewEnvLabels(preview.Name)
	labels["klados.io/component"] = "hook"
	if err := c.List(ctx, jobs, client.InNamespace(preview.Spec.BaseNamespace), client.MatchingLabels(labels)); err != nil {
		return err
	}
	bg := metav1.DeletePropagationBackground
	for i := range jobs.Items {
		phase, name := hookJobIdentity(&jobs.Items[i])
		if phase != "pre" {
			continue
		}
		if hookJobIsProfile(&jobs.Items[i]) {
			if _, ok := activeProfile[name]; ok {
				continue
			}
		} else {
			if _, ok := activeCaller[name]; ok {
				continue
			}
		}
		if err := c.Delete(ctx, &jobs.Items[i], &client.DeleteOptions{PropagationPolicy: &bg}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func deleteSpecificHookJobs(ctx context.Context, c client.Client, preview *previewv1alpha1.PreviewEnvironment, phase string, hooks []previewv1alpha1.HookJobSpec) {
	ns := preview.Spec.BaseNamespace
	bg := metav1.DeletePropagationBackground
	for _, h := range hooks {
		jobName := hookJobName(phase, preview.Name, h.Name, preview.Generation, h.RunPolicy)
		_ = c.Delete(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: jobName}}, &client.DeleteOptions{PropagationPolicy: &bg})
	}
}

// isReservedHookEnv identifies Klados-managed hook environment variables that neither
// callers nor hook definitions may overwrite or remove (S9).
func isReservedHookEnv(name string) bool {
	upper := strings.ToUpper(strings.TrimSpace(name))
	switch upper {
	case "PREVIEW_ID", "PREVIEW_NAMESPACE", "BASE_NAMESPACE",
		"KLADOS_HOOK_PHASE", "KLADOS_HOOK_NAME", "KLADOS_HOOK_ORIGIN",
		"KLADOS_OUTPUT_FILE", "KLADOS_OUTPUT_SECRET":
		return true
	}
	return strings.HasPrefix(upper, "KLADOS_PVC_")
}

// isUnsafeInjectedEnvName rejects reserved Klados env vars and shell/runtime hijack env vars
// (e.g. BASH_ENV, LD_PRELOAD, PATH, NODE_OPTIONS, KUBECONFIG) from caller-chosen DB/Redis env
// names and hook outputs that get injected into preview Secrets and hook Jobs (S9).
func isUnsafeInjectedEnvName(name string) bool {
	if isReservedHookEnv(name) {
		return true
	}
	upper := strings.ToUpper(strings.TrimSpace(name))
	switch upper {
	case "BASH_ENV", "ENV", "IFS", "PATH", "CDPATH", "GLOBIGNORE", "SHELLOPTS", "BASHOPTS",
		"LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT", "DYLD_INSERT_LIBRARIES", "DYLD_LIBRARY_PATH",
		"KUBECONFIG", "NODE_OPTIONS", "PYTHONPATH", "PYTHONSTARTUP", "PERL5OPT", "PERL5LIB",
		"RUBYOPT", "GCONV_PATH", "TMPDIR", "GIT_SSH_COMMAND",
		"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "SSL_CERT_FILE", "SSL_CERT_DIR":
		return true
	}
	return strings.HasPrefix(upper, "BASH_FUNC_")
}

// hookOutputsResult separates trusted ServiceProfile hook outputs from caller-defined hook outputs (S9).
type hookOutputsResult struct {
	All     map[string]string
	Profile map[string]string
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
) (bool, hookOutputsResult, []string, string, error) {
	if len(hooks) == 0 {
		return true, hookOutputsResult{}, nil, "", nil
	}
	ns := preview.Spec.BaseNamespace
	collectedOutputs := map[string]string{}
	profileOutputs := map[string]string{}
	completedSet := make(map[string]struct{}, len(completedHooks))
	for _, k := range completedHooks {
		completedSet[k] = struct{}{}
	}
	var newlyCompleted []string

	for _, h := range hooks {
		_, isProfileHook := profileHookNames[phase+":"+h.Name]
		compKey := hookCompletionKeyForOrigin(phase, h.Name, preview.Generation, h.RunPolicy, isProfileHook)
		if _, alreadyDone := completedSet[compKey]; alreadyDone {
			// Already recorded as completed in Status.CompletedHooks — never re-run after Job TTL expiry (X3).
			// Best-effort read outputs if the finished Job/Pod is still around and matches this hook's identity.
			if phase == "pre" {
				jobName := hookJobName(phase, preview.Name, h.Name, preview.Generation, h.RunPolicy)
				for k, v := range collectHookJobOutputs(ctx, c, ns, jobName, phase, h.Name, isProfileHook) {
					if isUnsafeInjectedEnvName(k) {
						continue
					}
					collectedOutputs[k] = v
					if isProfileHook {
						profileOutputs[k] = v
					}
				}
			}
			continue
		}

		jobName := hookJobName(phase, preview.Name, h.Name, preview.Generation, h.RunPolicy)
		existing := &batchv1.Job{}
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, existing)
		if apierrors.IsNotFound(err) {
			job := buildHookJob(ns, jobName, phase, preview, h, hasPreviewSecret, isProfileHook, extraEnv, defaults, scheme)
			if createErr := c.Create(ctx, job); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				return false, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, "", fmt.Errorf("create %s hook job %s: %w", phase, jobName, createErr)
			}
			return false, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, fmt.Sprintf("Running %s hook %q (Job %s)", phase, h.Name, jobName), nil
		} else if err != nil {
			return false, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, "", err
		}

		// Another hook or origin's Job must never count as this hook's Job (S10).
		if _, owner := hookJobIdentity(existing); owner != "" && (owner != h.Name || hookJobIsProfile(existing) != isProfileHook) {
			bg := metav1.DeletePropagationBackground
			if delErr := c.Delete(ctx, existing, &client.DeleteOptions{PropagationPolicy: &bg}); delErr != nil && !apierrors.IsNotFound(delErr) {
				return false, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, "", delErr
			}
			return false, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, fmt.Sprintf("Replacing Job %s of hook %q with %s hook %q", jobName, owner, phase, h.Name), nil
		}

		if existing.Status.Succeeded > 0 {
			if phase == "pre" {
				out := collectHookJobOutputs(ctx, c, ns, jobName, phase, h.Name, isProfileHook)
				for k, v := range out {
					if isUnsafeInjectedEnvName(k) {
						continue
					}
					collectedOutputs[k] = v
					if isProfileHook {
						profileOutputs[k] = v
					}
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
			return false, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, "", fmt.Errorf("%s hook %q (Job %s) failed", phase, h.Name, jobName)
		}

		return false, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, fmt.Sprintf("Waiting for %s hook %q (Job %s) to complete", phase, h.Name, jobName), nil
	}

	// Also merge optional prev-<preview>-hook-outputs Secret (for hooks writing >4KiB outputs directly).
	// If any caller-defined preProvision hook exists, treat this shared Secret as caller-scoped (not profile-trusted).
	if phase == "pre" {
		hasCallerPreHook := false
		for _, h := range hooks {
			if _, isProf := profileHookNames["pre:"+h.Name]; !isProf {
				hasCallerPreHook = true
				break
			}
		}
		outSec := &corev1.Secret{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: hookOutputSecretName(preview.Name)}, outSec); err == nil {
			for k, v := range outSec.Data {
				if isUnsafeInjectedEnvName(k) {
					continue
				}
				collectedOutputs[k] = string(v)
				if !hasCallerPreHook {
					profileOutputs[k] = string(v)
				}
			}
			for k, v := range outSec.StringData {
				if isUnsafeInjectedEnvName(k) {
					continue
				}
				collectedOutputs[k] = v
				if !hasCallerPreHook {
					profileOutputs[k] = v
				}
			}
		}
	}

	return true, hookOutputsResult{All: collectedOutputs, Profile: profileOutputs}, newlyCompleted, fmt.Sprintf("All %d %s hook(s) completed", len(hooks), phase), nil
}

// collectHookJobOutputs reads structured KEY=VALUE or JSON outputs from the succeeded Job pod's
// termination message (written to $KLADOS_OUTPUT_FILE, zero RBAC required in the hook container).
// It verifies the Job still exists and belongs to the expected hook phase, exact name, and origin
// so one hook's outputs can never be attributed to another hook (S9).
func collectHookJobOutputs(ctx context.Context, c client.Client, ns, jobName, expectedPhase, expectedHookName string, expectedIsProfile bool) map[string]string {
	job := &batchv1.Job{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, job); err != nil {
		return nil
	}
	jobPhase, jobHookName := hookJobIdentity(job)
	if jobPhase != expectedPhase || jobHookName != expectedHookName || hookJobIsProfile(job) != expectedIsProfile {
		return nil
	}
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
	if err := c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: profileHookSecretName(preview.Name)}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// hookJobIdentity returns the phase and exact hook name a hook Job was created for. Both come from
// reserved env vars, which neither callers nor hook definitions can override.
func hookJobIdentity(job *batchv1.Job) (phase, hookName string) {
	for _, ctr := range job.Spec.Template.Spec.Containers {
		for _, e := range ctr.Env {
			switch e.Name {
			case "KLADOS_HOOK_PHASE":
				phase = e.Value
			case "KLADOS_HOOK_NAME":
				hookName = e.Value
			}
		}
	}
	return phase, hookName
}

// hookJobIsProfile reports whether a hook Job was created for a ServiceProfile hook (S9/S10).
func hookJobIsProfile(job *batchv1.Job) bool {
	for _, ctr := range job.Spec.Template.Spec.Containers {
		for _, e := range ctr.Env {
			if e.Name == "KLADOS_HOOK_ORIGIN" {
				return e.Value == "profile"
			}
		}
	}
	return false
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

// hookTokenFile is where a hook that sets tokenAudience finds its ServiceAccount token.
const hookTokenFile = "/var/run/secrets/klados/token"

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

	hookOrigin := "caller"
	if isProfileHook {
		hookOrigin = "profile"
	}
	env := []corev1.EnvVar{
		{Name: "PREVIEW_ID", Value: preview.Name},
		{Name: "PREVIEW_NAMESPACE", Value: preview.Namespace},
		{Name: "BASE_NAMESPACE", Value: preview.Spec.BaseNamespace},
		{Name: "KLADOS_HOOK_PHASE", Value: phase},
		{Name: "KLADOS_HOOK_NAME", Value: h.Name},
		{Name: "KLADOS_HOOK_ORIGIN", Value: hookOrigin},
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
		secName := preview.SecretName()
		if isProfileHook {
			// Profile hooks mount ONLY the trusted profile-secrets Secret (DB/Redis + profile hook outputs),
			// never caller hook outputs (S9).
			secName = profileHookSecretName(preview.Name)
		}
		envFrom = append(envFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: secName},
				Optional:             &opt,
			},
		})
	}
	envFrom = append(envFrom, h.EnvFrom...)

	hookLabelVal := h.Name
	if len(hookLabelVal) > 63 || !validK8sLabelValRe.MatchString(hookLabelVal) {
		hookLabelVal = safeResourceName(h.Name)
	}
	labels := previewEnvLabels(preview.Name)
	labels["klados.io/component"] = "hook"
	labels["klados.io/hook-phase"] = phase
	labels["klados.io/hook-name"] = hookLabelVal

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
	if aud := strings.TrimSpace(h.TokenAudience); aud != "" {
		podSpec.Volumes = []corev1.Volume{{
			Name: "klados-token",
			VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
					Audience: aud,
					Path:     path.Base(hookTokenFile),
				}}},
			}},
		}}
		podSpec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
			Name: "klados-token", MountPath: path.Dir(hookTokenFile), ReadOnly: true,
		}}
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
