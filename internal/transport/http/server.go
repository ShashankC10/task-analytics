package httpapi

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"time"

	"task-analytics/internal/config"
	"task-analytics/internal/docs"
	store "task-analytics/internal/store/opensearch"
)

type Server struct {
	srv    *http.Server
	store  *store.Store
	logger *log.Logger
}

func NewServer(cfg config.HTTPConfig, store *store.Store, logger *log.Logger) *Server {
	mux := http.NewServeMux()
	server := &Server{
		store:  store,
		logger: logger,
		srv: &http.Server{
			Addr:         cfg.Addr,
			Handler:      mux,
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 15 * time.Second,
		},
	}

	mux.HandleFunc("/healthz", server.healthHandler)
	mux.HandleFunc("/events", server.eventsHandler)
	mux.HandleFunc("/openapi.yaml", server.openapiHandler)
	return server
}

func (s *Server) Start() error {
	s.logger.Printf("http listening on %s", s.srv.Addr)
	err := s.srv.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}

func (s *Server) healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) eventsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	filters := store.SearchFilters{
		Action:     r.URL.Query().Get("action"),
		FromStatus: r.URL.Query().Get("fromStatus"),
		ToStatus:   r.URL.Query().Get("toStatus"),
		Priority:   r.URL.Query().Get("priority"),
	}

	if taskIDStr := r.URL.Query().Get("taskId"); taskIDStr != "" {
		if parsed, err := strconv.ParseInt(taskIDStr, 10, 64); err == nil {
			filters.TaskID = &parsed
		} else {
			http.Error(w, "invalid taskId", http.StatusBadRequest)
			return
		}
	}

	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		if parsed, err := strconv.Atoi(limitStr); err == nil {
			filters.Limit = parsed
		} else {
			http.Error(w, "invalid limit", http.StatusBadRequest)
			return
		}
	}

	events, err := s.store.SearchEvents(r.Context(), filters)
	if err != nil {
		s.logger.Printf("search error: %v", err)
		http.Error(w, "search failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(events); err != nil {
		s.logger.Printf("encode response error: %v", err)
	}
}

func (s *Server) openapiHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(docs.OpenAPISpec)
}
