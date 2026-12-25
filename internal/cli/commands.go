package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/spichen/klados/api/v1alpha1"
	"github.com/spichen/klados/internal/version"
)

func newStatusCmd(gf *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "status <name>",
		Short: "Show status, preview URL, routing header, and DB/Redis info",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, _, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
			}
			p := &previewv1alpha1.PreviewEnvironment{}
			if err := c.Get(cmd.Context(), types.NamespacedName{Namespace: gf.namespace, Name: args[0]}, p); err != nil {
				return err
			}
			return printSummary(cmd.OutOrStdout(), summarizePreview(p), gf.asJSON)
		},
	}
}

func newListCmd(gf *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List active PreviewEnvironments in the namespace",
		RunE: func(cmd *cobra.Command, _ []string) error {
			c, _, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
			}
			list := &previewv1alpha1.PreviewEnvironmentList{}
			if err := c.List(cmd.Context(), list, client.InNamespace(gf.namespace)); err != nil {
				return err
			}
			summaries := make([]PreviewSummary, 0, len(list.Items))
			for i := range list.Items {
				summaries = append(summaries, summarizePreview(&list.Items[i]))
			}
			if gf.asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(summaries)
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "NAME\tPHASE\tSERVICE\tURL\tPG_DB\tREDIS\tEXPIRES")
			for _, s := range summaries {
				redisStr := "-"
				if s.RedisService != "" {
					redisStr = s.RedisService
				} else if s.RedisDbIndex != nil {
					redisStr = fmt.Sprintf("%d", *s.RedisDbIndex)
				}
				pgStr := s.PostgresDatabase
				if pgStr == "" {
					pgStr = "-"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					s.Name, s.Phase, s.TargetService, s.PreviewURL, pgStr, redisStr, s.ExpiresAt)
			}
			return tw.Flush()
		},
	}
}

// sortPodsNewestFirst prefers Running pods and orders by CreationTimestamp descending (L9).
func sortPodsNewestFirst(pods []corev1.Pod) {
	sort.SliceStable(pods, func(i, j int) bool {
		iRunning := pods[i].Status.Phase == corev1.PodRunning
		jRunning := pods[j].Status.Phase == corev1.PodRunning
		if iRunning != jRunning {
			return iRunning
		}
		return pods[i].CreationTimestamp.After(pods[j].CreationTimestamp.Time)
	})
}

func newLogsCmd(gf *globalFlags) *cobra.Command {
	var (
		service   string
		container string
		tail      int64
		follow    bool
		allPods   bool
		previous  bool
	)
	cmd := &cobra.Command{
		Use:   "logs <name>",
		Short: "Fetch logs from the newest preview pod (or all pods with --all)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, cs, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
			}
			p := &previewv1alpha1.PreviewEnvironment{}
			if err := c.Get(cmd.Context(), types.NamespacedName{Namespace: gf.namespace, Name: args[0]}, p); err != nil {
				return err
			}

			svcs := p.EffectiveServices()
			targetService := service
			containerName := container
			if targetService == "" {
				// Prefer ServiceProfile-expanded Status.Services when available so profile-mapped workloads are found.
				if len(p.Status.Services) > 0 {
					targetService = p.Status.Services[0].TargetService
				} else if len(svcs) > 0 {
					targetService = svcs[0].TargetService
				}
				if containerName == "" && len(svcs) > 0 {
					containerName = svcs[0].ContainerName
				}
			} else if containerName == "" {
				for _, s := range svcs {
					if s.TargetService == targetService {
						containerName = s.ContainerName
						break
					}
				}
			}

			labelSelector := fmt.Sprintf("klados.io/environment=%s", p.Name)
			if !allPods || service != "" {
				labelSelector = fmt.Sprintf("klados.io/environment=%s,klados.io/service=%s", p.Name, targetService)
			}

			pods, err := cs.CoreV1().Pods(p.Spec.BaseNamespace).List(cmd.Context(), metav1.ListOptions{
				LabelSelector: labelSelector,
			})
			if err != nil {
				return err
			}
			if len(pods.Items) == 0 {
				return fmt.Errorf("no pods found for preview %s in namespace %s (selector: %s)", p.Name, p.Spec.BaseNamespace, labelSelector)
			}

			sortPodsNewestFirst(pods.Items)

			targets := pods.Items[:1]
			if allPods {
				targets = pods.Items
			}

			for _, pod := range targets {
				opts := &corev1.PodLogOptions{
					Container: containerName,
					Follow:    follow && !allPods,
					Previous:  previous,
				}
				if tail > 0 {
					opts.TailLines = &tail
				}

				stream, err := cs.CoreV1().Pods(p.Spec.BaseNamespace).GetLogs(pod.Name, opts).Stream(cmd.Context())
				if err != nil {
					if allPods {
						fmt.Fprintf(cmd.ErrOrStderr(), "[%s] error fetching logs: %v\n", pod.Name, err)
						continue
					}
					return err
				}
				if allPods {
					scanner := bufio.NewScanner(stream)
					scanner.Buffer(make([]byte, 64*1024), 1024*1024)
					for scanner.Scan() {
						fmt.Fprintf(cmd.OutOrStdout(), "[%s] %s\n", pod.Name, scanner.Text())
					}
					scanErr := scanner.Err()
					_ = stream.Close()
					if scanErr != nil {
						fmt.Fprintf(cmd.ErrOrStderr(), "[%s] error reading logs: %v\n", pod.Name, scanErr)
					}
				} else {
					_, copyErr := io.Copy(cmd.OutOrStdout(), stream)
					_ = stream.Close()
					if copyErr != nil {
						return copyErr
					}
				}
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&service, "service", "s", "", "Target service name (for multi-service previews; defaults to first service)")
	cmd.Flags().StringVarP(&container, "container", "c", "", "Container or initContainer name")
	cmd.Flags().Int64Var(&tail, "tail", 100, "Number of recent log lines to display")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "Stream logs continuously (single pod)")
	cmd.Flags().BoolVar(&allPods, "all", false, "Print logs from all matching preview pods")
	cmd.Flags().BoolVarP(&previous, "previous", "p", false, "Print logs for the previous terminated container instance")
	return cmd
}

// newRenewCmd extends a live PreviewEnvironment's TTL by updating klados.io/renewed-at (L5).
func newRenewCmd(gf *globalFlags) *cobra.Command {
	var newTTL string
	cmd := &cobra.Command{
		Use:   "renew <name>",
		Short: "Extend a PreviewEnvironment's TTL from now",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if newTTL != "" {
				if d, err := time.ParseDuration(newTTL); err != nil || d <= 0 {
					return fmt.Errorf("invalid --ttl %q", newTTL)
				}
			}
			c, _, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
			}
			key := types.NamespacedName{Namespace: gf.namespace, Name: name}
			nowStr := time.Now().UTC().Format(time.RFC3339)
			var effectiveTTL string
			if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
				p := &previewv1alpha1.PreviewEnvironment{}
				if getErr := c.Get(cmd.Context(), key, p); getErr != nil {
					return getErr
				}
				if p.Annotations == nil {
					p.Annotations = map[string]string{}
				}
				p.Annotations["klados.io/renewed-at"] = nowStr
				if newTTL != "" {
					p.Spec.TTL = newTTL
				}
				if updErr := c.Update(cmd.Context(), p); updErr != nil {
					return updErr
				}
				effectiveTTL = p.EffectiveTTL()
				return nil
			}); err != nil {
				return fmt.Errorf("renew PreviewEnvironment: %w", err)
			}
			if gf.asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(map[string]string{
					"name":      name,
					"namespace": gf.namespace,
					"renewedAt": nowStr,
					"ttl":       effectiveTTL,
				})
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Renewed PreviewEnvironment %s/%s (ttl=%s from %s)\n", gf.namespace, name, effectiveTTL, nowStr)
			return nil
		},
	}
	cmd.Flags().StringVar(&newTTL, "ttl", "", "Optional new TTL duration (e.g. 24h, 48h)")
	return cmd
}

func newDownCmd(gf *globalFlags) *cobra.Command {
	var (
		wait    bool
		timeout time.Duration
	)
	cmd := &cobra.Command{
		Use:   "down <name>",
		Short: "Delete a PreviewEnvironment and trigger DB/Redis/route cleanup",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			c, _, err := newKubeClient(gf.kubeconfig)
			if err != nil {
				return err
			}
			key := types.NamespacedName{Namespace: gf.namespace, Name: name}
			p := &previewv1alpha1.PreviewEnvironment{}
			if err := c.Get(cmd.Context(), key, p); err != nil {
				if apierrors.IsNotFound(err) {
					if gf.asJSON {
						enc := json.NewEncoder(cmd.OutOrStdout())
						return enc.Encode(map[string]string{
							"name":      name,
							"namespace": gf.namespace,
							"status":    "already_deleted",
						})
					}
					fmt.Fprintf(cmd.OutOrStdout(), "PreviewEnvironment %s/%s already deleted\n", gf.namespace, name)
					return nil
				}
				return err
			}
			if err := c.Delete(cmd.Context(), p); err != nil {
				return err
			}
			if wait {
				waitCtx, cancel := context.WithTimeout(cmd.Context(), timeout)
				defer cancel()
				ticker := time.NewTicker(2 * time.Second)
				defer ticker.Stop()
				for {
					check := &previewv1alpha1.PreviewEnvironment{}
					if getErr := c.Get(waitCtx, key, check); apierrors.IsNotFound(getErr) {
						break
					} else if getErr != nil {
						return getErr
					}
					select {
					case <-waitCtx.Done():
						return fmt.Errorf("timed out waiting for PreviewEnvironment %s/%s deletion", gf.namespace, name)
					case <-ticker.C:
					}
				}
			}
			if gf.asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				return enc.Encode(map[string]string{
					"name":      name,
					"namespace": gf.namespace,
					"status":    "deleted",
				})
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Deleted PreviewEnvironment %s/%s\n", gf.namespace, name)
			return nil
		},
	}
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until finalizer teardown finishes")
	cmd.Flags().DurationVar(&timeout, "timeout", 3*time.Minute, "Maximum duration to wait when --wait is set")
	return cmd
}

func newVersionCmd(gf *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the klados CLI version",
		RunE: func(cmd *cobra.Command, _ []string) error {
			info := version.Get()
			if gf.asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(info)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "klados %s\n", version.String())
			return nil
		},
	}
}
