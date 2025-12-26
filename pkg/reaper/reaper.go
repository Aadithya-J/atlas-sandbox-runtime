package reaper

import (
	"context"
	"log/slog"
	"time"

	"atlas/pkg/config"
	"atlas/pkg/k8s"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Reaper struct {
	clients  *k8s.Clients
	logger   *slog.Logger
	MaxAge   time.Duration
	Interval time.Duration
}

type drainCtxKey struct{}

func New(clients *k8s.Clients, logger *slog.Logger) *Reaper {
	return &Reaper{
		clients:  clients,
		logger:   logger,
		MaxAge:   2 * time.Hour,
		Interval: 5 * time.Minute,
	}
}

func (r *Reaper) Start(ctx context.Context) {
	ticker := time.NewTicker(r.Interval)
	defer ticker.Stop()

	r.runOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.runOnce(ctx)
		}
	}
}

func (r *Reaper) runOnce(ctx context.Context) {
	ctxList, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	pods, err := r.clients.Clientset.CoreV1().Pods(config.Namespace).List(ctxList, metav1.ListOptions{
		LabelSelector: config.ManagedByLabel + "=" + config.ManagedByValue,
	})
	if err != nil {
		r.logger.Error("reaper list pods failed", slog.Any("err", err))
		return
	}

	cutoff := time.Now().Add(-r.MaxAge)
	for _, p := range pods.Items {
		if p.Status.StartTime == nil {
			continue
		}
		if p.Status.StartTime.Time.After(cutoff) {
			continue
		}

		id := p.Labels[config.AtlasIDLabel]
		if id == "" {
			continue
		}
		depName := "dep-" + id
		ctxDel, cancelDel := context.WithTimeout(ctx, 5*time.Second)
		_ = r.clients.Clientset.AppsV1().Deployments(config.Namespace).Delete(ctxDel, depName, metav1.DeleteOptions{})
		cancelDel()
		r.logger.Info("reaper deleted aged sandbox", slog.String("id", id), slog.String("deployment", depName))

		go r.cleanupResidual(id)
	}
}

func (r *Reaper) cleanupResidual(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_ = r.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Delete(ctx, "ing-"+id, metav1.DeleteOptions{})
	_ = r.clients.Clientset.NetworkingV1().Ingresses(config.Namespace).Delete(ctx, "ing-"+id+"-pub", metav1.DeleteOptions{})
	_ = r.clients.Dynamic.Resource(k8s.MiddlewareGVR()).Namespace(config.Namespace).Delete(ctx, "mw-"+id, metav1.DeleteOptions{})
	_ = r.clients.Clientset.NetworkingV1().NetworkPolicies(config.Namespace).Delete(ctx, "np-"+id, metav1.DeleteOptions{})
	_ = r.clients.Clientset.CoreV1().Services(config.Namespace).Delete(ctx, "svc-"+id, metav1.DeleteOptions{})
}

func (r *Reaper) DrainExisting(ctx context.Context) error {
	ctx = context.WithValue(ctx, drainCtxKey{}, struct{}{})
	ctxList, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := r.clients.Clientset.CoreV1().Pods(config.Namespace).List(ctxList, metav1.ListOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
