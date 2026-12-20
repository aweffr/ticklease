package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/aweffr/ticklease"
	"github.com/gin-gonic/gin"
	"github.com/go-chi/chi/v5"
)

// Both routers pass the HTTP request context only to database operations.
// The scheduler gives the background job its own context.
func routes(router string, s *ticklease.Scheduler) (http.Handler, error) {
	list := history(s.Runs)
	submit := func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			http.Error(w, "missing Idempotency-Key", http.StatusBadRequest)
			return
		}
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, ticklease.MaxPayloadBytes))
		if err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}
		id, err := s.Enqueue(r.Context(), ticklease.Request{Job: jobName, Key: key, Payload: data})
		switch {
		case errors.Is(err, ticklease.ErrConflict):
			http.Error(w, "key already used with a different payload", http.StatusConflict)
		case err != nil:
			http.Error(w, "enqueue unavailable", http.StatusServiceUnavailable)
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Location", "/runs/"+id)
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]string{"id": id})
		}
	}
	get := func(w http.ResponseWriter, r *http.Request, id string) {
		run, err := s.GetRun(r.Context(), id)
		switch {
		case errors.Is(err, sql.ErrNoRows) || err == nil && run.Name != jobName:
			http.NotFound(w, r)
		case err != nil:
			http.Error(w, "history unavailable", http.StatusServiceUnavailable)
		default:
			writeHistory(w, summary(run))
		}
	}
	switch router {
	case "chi":
		r := chi.NewRouter()
		r.Post("/runs", submit)
		r.Get("/runs", list)
		r.Get("/runs/{id}", func(w http.ResponseWriter, req *http.Request) { get(w, req, chi.URLParam(req, "id")) })
		return r, nil
	case "gin":
		r := gin.New()
		r.POST("/runs", gin.WrapF(submit))
		r.GET("/runs", gin.WrapF(list))
		r.GET("/runs/:id", func(c *gin.Context) { get(c.Writer, c.Request, c.Param("id")) })
		return r, nil
	default:
		return nil, fmt.Errorf("unknown router %q, use chi or gin", router)
	}
}

// Expose only the fields needed here. Production handlers may put private
// information in payloads or error messages.
type entry struct {
	ID          string    `json:"id"`
	ScheduledAt time.Time `json:"scheduled_at"`
	Status      string    `json:"status"`
	Attempt     int       `json:"attempt"`
	MaxAttempts int       `json:"max_attempts"`
}

func summary(run ticklease.Run) entry {
	return entry{run.ID, run.ScheduledAt, run.Status, run.Attempt, run.MaxAttempts}
}

func history(list func(context.Context, string, int) ([]ticklease.Run, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		runs, err := list(ctx, jobName, 20)
		if err != nil {
			http.Error(w, "history unavailable", http.StatusServiceUnavailable)
			return
		}
		out := make([]entry, 0, len(runs))
		for _, run := range runs {
			out = append(out, summary(run))
		}
		writeHistory(w, out)
	}
}

func writeHistory(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(data)
}
