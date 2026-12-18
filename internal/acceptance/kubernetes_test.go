//go:build integration

package acceptance

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/model"
	"github.com/fluxpipe/fluxpipe/internal/scheduler"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestT08LeaderTakeover(t *testing.T) {
	if os.Getenv("FLUXPIPE_KUBE_TEST") != "1" {
		t.Skip("isolated Kubernetes cluster required")
	}
	f := setup(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	a, e := scheduler.New(f.repo, log)
	if e != nil {
		t.Fatal(e)
	}
	b, e := scheduler.New(f.repo, log)
	if e != nil {
		t.Fatal(e)
	}
	ns := unique()
	_, e = a.Client.CoreV1().Namespaces().Create(f.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer a.Client.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{})
	a.Namespace = ns
	b.Namespace = ns
	a.Image = "fluxpipe-worker:local"
	b.Image = a.Image
	a.Secret = "connections"
	b.Secret = a.Secret
	task := f.task(t, topic(t), model.CreateTaskRequest{})
	ctxA, cancelA := context.WithCancel(f.ctx)
	ctxB, cancelB := context.WithCancel(f.ctx)
	defer cancelA()
	defer cancelB()
	go a.Run(ctxA)
	go b.Run(ctxB)
	holder := func() string {
		l, e := a.Client.CoordinationV1().Leases(ns).Get(f.ctx, "fluxpipe-scheduler", metav1.GetOptions{})
		if e != nil || l.Spec.HolderIdentity == nil {
			return ""
		}
		return *l.Spec.HolderIdentity
	}
	wait(t, f.ctx, func() bool { return holder() != "" })
	first := holder()
	wait(t, f.ctx, func() bool {
		_, e := a.Client.AppsV1().Deployments(ns).Get(f.ctx, "fluxpipe-"+task.ID, metav1.GetOptions{})
		return e == nil
	})
	if first == a.Identity {
		cancelA()
	} else {
		cancelB()
	}
	wait(t, f.ctx, func() bool { h := holder(); return h != "" && h != first })
	old := a
	if first == b.Identity {
		old = b
	}
	// A stale controller must reject reconciliation after losing its lease.
	if e := old.Reconcile(f.ctx, -1); e == nil {
		t.Fatal("stale controller accepted")
	}
	time.Sleep(500 * time.Millisecond)
}
