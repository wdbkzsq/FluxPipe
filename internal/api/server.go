package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/fluxpipe/fluxpipe/internal/model"
	"github.com/fluxpipe/fluxpipe/internal/store"
)

type Server struct {
	repo   *store.Store
	logger *slog.Logger
	mux    *http.ServeMux
}

func New(repo *store.Store, logger *slog.Logger) http.Handler {
	s := &Server{repo: repo, logger: logger, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	s.mux.HandleFunc("POST /api/v1/tasks", s.createTask)
	s.mux.HandleFunc("GET /api/v1/tasks", s.listTasks)
	s.mux.HandleFunc("GET /api/v1/tasks/{id}", s.getTask)
	s.mux.HandleFunc("POST /api/v1/tasks/{id}/actions/{action}", s.transition)
	return s.logging(s.mux)
}

func (s *Server) createTask(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var req model.CreateTaskRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON request")
		return
	}
	req.Name, req.Topic = strings.TrimSpace(req.Name), strings.TrimSpace(req.Topic)
	if req.Name == "" || req.Topic == "" {
		writeError(w, http.StatusBadRequest, "name and topic are required")
		return
	}
	task, err := s.repo.CreateTask(r.Context(), req)
	if err != nil {
		s.logger.Error("create task", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create task")
		return
	}
	writeJSON(w, http.StatusCreated, task)
}

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	tasks, err := s.repo.ListTasks(r.Context())
	if err != nil {
		s.logger.Error("list tasks", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list tasks")
		return
	}
	writeJSON(w, http.StatusOK, tasks)
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	task, err := s.repo.GetTask(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		s.logger.Error("get task", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get task")
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) transition(w http.ResponseWriter, r *http.Request) {
	statuses := map[string]string{"start": "RUNNING", "resume": "RUNNING", "pause": "PAUSED", "stop": "STOPPED"}
	status, ok := statuses[r.PathValue("action")]
	if !ok {
		writeError(w, http.StatusBadRequest, "action must be start, pause, resume, or stop")
		return
	}
	task, err := s.repo.SetStatus(r.Context(), r.PathValue("id"), status)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		s.logger.Error("change task state", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to change task state")
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.logger.Info("http request", "method", r.Method, "path", r.URL.Path, "remote", r.RemoteAddr)
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
