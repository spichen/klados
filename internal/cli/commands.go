package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	previewv1alpha1 "github.com/preview-op/preview-env-operator/api/v1alpha1"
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
			fmt.Fprintln(tw, "NAME\tPHASE\tSERVICE\tURL\tPG_DB\tREDIS_DB\tEXPIRES")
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

func newLogsCmd(gf *globalFlags) *cobra.Command {
	var (
		service string
		tail    int64
		follow  bool
	)
	cmd := &cobra.Command{
		Use:   "logs <name>",
		Short: "Fetch logs from a preview pod",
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
			containerName := p.Spec.ContainerName
			if targetService == "" && len(svcs) > 0 {
				targetService = svcs[0].TargetService
				containerName = svcs[0].ContainerName
			} else {
				for _, s := range svcs {
					if s.TargetService == targetService {
						containerName = s.ContainerName
						break
					}
				}
			}

			pods, err := cs.CoreV1().Pods(p.Spec.BaseNamespace).List(cmd.Context(), metav1.ListOptions{
				LabelSelector: fmt.Sprintf("preview.dev/environment=%s,preview.dev/service=%s", p.Name, targetService),
			})
			if err != nil {
				return err
			}
			if len(pods.Items) == 0 {
				return fmt.Errorf("no pods found for preview %s (service %s) in namespace %s", p.Name, targetService, p.Spec.BaseNamespace)
			}

			podName := pods.Items[0].Name
			opts := &corev1.PodLogOptions{
				Container: containerName,
				Follow:    follow,
			}
			if tail > 0 {
				opts.TailLines = &tail
			}

			stream, err := cs.CoreV1().Pods(p.Spec.BaseNamespace).GetLogs(podName, opts).Stream(cmd.Context())
			if err != nil {
				return err
			}
			defer stream.Close()
			_, err = io.Copy(cmd.OutOrStdout(), stream)
			return err
		},
	}
	cmd.Flags().StringVarP(&service, "service", "s", "", "Target service name (for multi-service previews; defaults to first service)")
	cmd.Flags().Int64Var(&tail, "tail", 100, "Number of recent log lines to display")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "Stream logs continuously")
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
