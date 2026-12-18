package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/model"
	"github.com/fluxpipe/fluxpipe/internal/store"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

type Controller struct {
	Client                             kubernetes.Interface
	Repo                               *store.Store
	Namespace, Image, Secret, Identity string
	Log                                *slog.Logger
}

func New(repo *store.Store, log *slog.Logger) (*Controller, error) {
	var cfg *rest.Config
	var err error
	if path := os.Getenv("KUBECONFIG"); path != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", path)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, err
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	ns := os.Getenv("FLUXPIPE_NAMESPACE")
	if ns == "" {
		b, _ := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
		ns = string(b)
	}
	if ns == "" {
		ns = "default"
	}
	id, err := store.NewID()
	if err != nil {
		return nil, err
	}
	return &Controller{client, repo, ns, os.Getenv("FLUXPIPE_WORKER_IMAGE"), os.Getenv("FLUXPIPE_WORKER_SECRET"), id, log}, nil
}
func (c *Controller) Run(ctx context.Context) {
	for ctx.Err() == nil {
		lock := &resourcelock.LeaseLock{LeaseMeta: metav1.ObjectMeta{Name: "fluxpipe-scheduler", Namespace: c.Namespace}, Client: c.Client.CoordinationV1(), LockConfig: resourcelock.ResourceLockConfig{Identity: c.Identity}}
		leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{Lock: lock, LeaseDuration: 15 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: 2 * time.Second,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(lead context.Context) {
					if lead.Err() != nil {
						return
					}
					epoch, err := c.Repo.Fence(lead, c.Identity)
					if err != nil {
						c.Log.Error("claim fence", "error", err)
						return
					}
					ticker := time.NewTicker(3 * time.Second)
					defer ticker.Stop()
					for {
						if err := c.Reconcile(lead, epoch); err != nil && lead.Err() == nil {
							c.Log.Error("reconcile", "error", err)
						}
						select {
						case <-lead.Done():
							return
						case <-ticker.C:
						}
					}
				}, OnStoppedLeading: func() { c.Log.Info("scheduler leadership ended") },
			},
		})
		if ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}
func (c *Controller) valid(ctx context.Context, epoch int64) bool {
	if ctx.Err() != nil || !c.Repo.IsFence(ctx, c.Identity, epoch) {
		return false
	}
	l, err := c.Client.CoordinationV1().Leases(c.Namespace).Get(ctx, "fluxpipe-scheduler", metav1.GetOptions{})
	return err == nil && l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == c.Identity
}
func (c *Controller) Reconcile(ctx context.Context, epoch int64) error {
	tasks, err := c.Repo.ListTasks(ctx)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if !c.valid(ctx, epoch) {
			return fmt.Errorf("leadership lost")
		}
		if t.Status == "CREATED" || t.Status == "STOPPED" || t.Status == "COMPLETED" || t.Status == "FAILED" {
			continue
		}
		if err = c.apply(ctx, t, epoch); err != nil {
			return err
		}
	}
	return nil
}
func (c *Controller) apply(ctx context.Context, t model.Task, epoch int64) error {
	name := "fluxpipe-" + t.ID
	deployments := c.Client.AppsV1().Deployments(c.Namespace)
	old, err := deployments.Get(ctx, name, metav1.GetOptions{})
	missing := apierrors.IsNotFound(err)
	if err != nil && !missing {
		return err
	}
	if t.Status == "STOPPING" {
		if missing {
			return c.Repo.SetRuntime(ctx, t.ID, "STOPPING", "STOPPED")
		}
		if old.Spec.Replicas != nil && *old.Spec.Replicas == 0 && old.Status.Replicas == 0 {
			return c.Repo.SetRuntime(ctx, t.ID, "STOPPING", "STOPPED")
		}
	}
	image := t.Image
	if image == "" {
		image = c.Image
	}
	if image == "" && t.Status != "STOPPING" {
		return fmt.Errorf("worker image missing for %s", t.ID)
	}
	if c.Secret == "" && t.Status != "STOPPING" {
		return fmt.Errorf("FLUXPIPE_WORKER_SECRET is required")
	}
	if !missing {
		if n, _ := strconv.ParseInt(old.Annotations["fluxpipe.io/epoch"], 10, 64); n > epoch {
			return fmt.Errorf("stale scheduler epoch")
		}
	}
	replicas := int32(t.Replicas)
	if t.Status == "STOPPING" {
		replicas = 0
	}
	labels := map[string]string{"app.kubernetes.io/name": "fluxpipe-worker", "fluxpipe.io/task": t.ID}
	probe := func() *corev1.Probe {
		return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt(9090)}}}
	}
	container := corev1.Container{Name: "worker", Image: image, Env: []corev1.EnvVar{{Name: "FLUXPIPE_TASK_ID", Value: t.ID}}, EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: c.Secret}}}}, Ports: []corev1.ContainerPort{{ContainerPort: 9090}}, ReadinessProbe: probe(), LivenessProbe: probe()}
	template := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "9090"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{container}}}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace, Labels: labels, Annotations: map[string]string{"fluxpipe.io/epoch": strconv.FormatInt(epoch, 10)}}, Spec: appsv1.DeploymentSpec{Replicas: &replicas, Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: template}}
	if !c.valid(ctx, epoch) {
		return fmt.Errorf("leadership lost")
	}
	if missing {
		_, err = deployments.Create(ctx, d, metav1.CreateOptions{})
		return err
	}
	// ResourceVersion makes concurrent updates conflict. Preserve API-managed fields.
	if old.Spec.Replicas != nil && *old.Spec.Replicas == replicas && old.Spec.Template.Spec.Containers[0].Image == image && old.Annotations["fluxpipe.io/epoch"] == d.Annotations["fluxpipe.io/epoch"] {
		return nil
	}
	old.Spec = d.Spec
	if old.Annotations == nil {
		old.Annotations = map[string]string{}
	}
	old.Annotations["fluxpipe.io/epoch"] = d.Annotations["fluxpipe.io/epoch"]
	_, err = deployments.Update(ctx, old, metav1.UpdateOptions{})
	return err
}
