package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"atlas/pkg/api"
	"atlas/pkg/k8s"

	"github.com/gofiber/fiber/v2"
)

type Server struct {
	app          *fiber.App
	orchestrator *k8s.Orchestrator
	logger       *slog.Logger
	ctx          context.Context
}

func New(orchestrator *k8s.Orchestrator, logger *slog.Logger, ctx context.Context) *Server {
	app := fiber.New(fiber.Config{
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 15 * time.Second,
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			code := http.StatusInternalServerError
			var fiberErr *fiber.Error
			if errors.As(err, &fiberErr) {
				code = fiberErr.Code
			}
			return c.Status(code).JSON(fiber.Map{"error": err.Error()})
		},
	})

	s := &Server{
		app:          app,
		orchestrator: orchestrator,
		logger:       logger,
		ctx:          ctx,
	}
	s.registerRoutes()
	return s
}

func (s *Server) registerRoutes() {
	s.app.Post("/sandboxes", s.createSandbox)
	s.app.Delete("/sandboxes/:id", s.deleteSandbox)
	s.app.Post("/sandboxes/:id/ports", s.addPort)
	s.app.Post("/sandboxes/:id/exec", s.execCommand)
	s.app.Post("/jobs", s.createJob)
}

func (s *Server) Listen(addr string) error {
	go func() {
		<-s.ctx.Done()
		s.logger.Info("shutting down server")
		_ = s.app.Shutdown()
	}()
	return s.app.Listen(addr)
}

func (s *Server) createSandbox(c *fiber.Ctx) error {
	var req api.SandboxRequest
	if err := c.BodyParser(&req); err != nil {
		return fiber.NewError(http.StatusBadRequest, "invalid JSON body")
	}
	if req.ID == "" {
		return fiber.NewError(http.StatusBadRequest, "id is required")
	}
	if req.Image == "" {
		return fiber.NewError(http.StatusBadRequest, "image is required")
	}

	ctx := userCtx(c)
	host, err := s.orchestrator.CreateSandbox(ctx, req)
	if err != nil {
		s.logger.Error("create sandbox failed", slog.String("id", req.ID), slog.Any("err", err))
		return fiber.NewError(http.StatusInternalServerError, err.Error())
	}

	return c.Status(http.StatusOK).JSON(fiber.Map{
		"host": host,
	})
}

func (s *Server) deleteSandbox(c *fiber.Ctx) error {
	id := c.Params("id")
	if id == "" {
		return fiber.NewError(http.StatusBadRequest, "id is required")
	}
	ctx := userCtx(c)
	if err := s.orchestrator.DeleteSandbox(ctx, id); err != nil {
		s.logger.Error("delete sandbox failed", slog.String("id", id), slog.Any("err", err))
		return fiber.NewError(http.StatusInternalServerError, err.Error())
	}
	return c.SendStatus(http.StatusAccepted)
}

func (s *Server) addPort(c *fiber.Ctx) error {
	id := c.Params("id")
	if id == "" {
		return fiber.NewError(http.StatusBadRequest, "id is required")
	}
	var req api.PortRequest
	if err := c.BodyParser(&req); err != nil {
		return fiber.NewError(http.StatusBadRequest, "invalid JSON body")
	}
	if req.Port == 0 {
		return fiber.NewError(http.StatusBadRequest, "port is required")
	}

	ctx := userCtx(c)
	host, err := s.orchestrator.AddPort(ctx, id, req)
	if err != nil {
		s.logger.Error("add port failed", slog.String("id", id), slog.Int("port", req.Port), slog.Any("err", err))
		return fiber.NewError(http.StatusInternalServerError, err.Error())
	}
	return c.Status(http.StatusOK).JSON(fiber.Map{
		"host": host,
	})
}

func (s *Server) createJob(c *fiber.Ctx) error {
	var req api.JobRequest
	if err := c.BodyParser(&req); err != nil {
		return fiber.NewError(http.StatusBadRequest, "invalid JSON body")
	}
	if req.Name == "" || req.Image == "" {
		return fiber.NewError(http.StatusBadRequest, "name and image are required")
	}
	ctx := userCtx(c)
	logs, err := s.orchestrator.RunJob(ctx, req)
	if err != nil {
		s.logger.Error("job failed", slog.String("name", req.Name), slog.Any("err", err))
		return fiber.NewError(http.StatusInternalServerError, err.Error())
	}
	return c.Status(http.StatusOK).JSON(fiber.Map{
		"logs": logs,
	})
}

func (s *Server) execCommand(c *fiber.Ctx) error {
	id := c.Params("id")
	if id == "" {
		return fiber.NewError(http.StatusBadRequest, "id is required")
	}
	var req api.ExecRequest
	if err := c.BodyParser(&req); err != nil {
		return fiber.NewError(http.StatusBadRequest, "invalid JSON body")
	}
	if len(req.Command) == 0 {
		return fiber.NewError(http.StatusBadRequest, "command is required")
	}

	ctx := userCtx(c)
	stdout, stderr, err := s.orchestrator.ExecCommand(ctx, id, req.Command)
	if err != nil {
		s.logger.Error("exec failed", slog.String("id", id), slog.Any("err", err))
		return fiber.NewError(http.StatusInternalServerError, err.Error())
	}
	return c.Status(http.StatusOK).JSON(fiber.Map{
		"stdout": stdout,
		"stderr": stderr,
	})
}

func userCtx(c *fiber.Ctx) context.Context {
	if ctx := c.UserContext(); ctx != nil {
		return ctx
	}
	return context.Background()
}
