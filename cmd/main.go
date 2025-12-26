package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"atlas/pkg/config"
	"atlas/pkg/k8s"
	"atlas/pkg/reaper"
	"atlas/pkg/server"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	clients, err := k8s.NewClients(rootCtx)
	if err != nil {
		logger.Error("init clients failed", slog.Any("err", err))
		os.Exit(1)
	}
	if err := k8s.EnsureNamespace(rootCtx, clients, config.Namespace); err != nil {
		logger.Error("ensure namespace failed", slog.Any("err", err))
		os.Exit(1)
	}

	orch := k8s.NewOrchestrator(clients, logger)
	srv := server.New(orch, logger, rootCtx)

	r := reaper.New(clients, logger)
	go r.Start(rootCtx)

	addr := ":8080"
	logger.Info("atlas control plane starting", slog.String("addr", addr), slog.String("namespace", config.Namespace))
	if err := srv.Listen(addr); err != nil {
		logger.Error("server exited", slog.Any("err", err))
		time.Sleep(500 * time.Millisecond)
		os.Exit(1)
	}
}
