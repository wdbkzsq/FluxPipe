package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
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
	s.mux.HandleFunc("POST /api/v1/tasks/{id}/scale", s.scale)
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
	if req.Mode == "" {
		req.Mode = "cdc"
	}
	if req.Replicas == 0 {
		req.Replicas = 1
	}
	if req.Replicas < 1 || req.Replicas > 100 || (req.Mode != "cdc" && req.Mode != "bounded") ||
		(req.Mode == "bounded" && (req.Limit < 1 || req.Limit > 1000000 || !regexp.MustCompile("^[a-zA-Z_][a-zA-Z0-9_]*$").MatchString(req.SourceTable))) {
		writeError(w, http.StatusBadRequest, "invalid mode, replicas, limit or source_table")
		return
	}
	task, err := s.repo.Create(r.Context(), req, r.Header.Get("Idempotency-Key"), actor(r))
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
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
	statuses := map[string]bool{"start": true, "resume": true, "pause": true, "stop": true}
	_, ok := statuses[r.PathValue("action")]
	if !ok {
		writeError(w, http.StatusBadRequest, "action must be start, pause, resume, or stop")
		return
	}
	task, err := s.repo.Transition(r.Context(), r.PathValue("id"), r.PathValue("action"), r.Header.Get("Idempotency-Key"), actor(r))
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		s.logger.Error("change task state", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to change task state")
		return
	}
	writeJSON(w, http.StatusAccepted, task)
}

func actor(r *http.Request) string { return "api:" + r.RemoteAddr }
func (s *Server) scale(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Replicas int `json:"replicas"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.Replicas < 1 || req.Replicas > 100 {
		writeError(w, 400, "replicas must be 1..100")
		return
	}
	if err := s.repo.SetReplicas(r.Context(), r.PathValue("id"), req.Replicas); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, 404, err.Error())
		} else {
			writeError(w, 500, "scale failed")
		}
		return
	}
	t, err := s.repo.GetTask(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, 500, "query failed")
		return
	}
	writeJSON(w, 202, t)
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
