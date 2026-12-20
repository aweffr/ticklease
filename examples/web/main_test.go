package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aweffr/ticklease"
)

func TestHistory(t *testing.T) {
	for _, tc := range []struct {
		name   string
		runs   []ticklease.Run
		err    error
		status int
		want   string
	}{
		{"empty", nil, nil, 200, "[]"},
		{"failed", []ticklease.Run{{Status: "failed", LastError: "secret"}}, nil, 200, `"status":"failed"`},
		{"unavailable", nil, errors.New("secret"), 503, "history unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := history(func(ctx context.Context, name string, limit int) ([]ticklease.Run, error) {
				if _, ok := ctx.Deadline(); !ok || name != jobName || limit != 20 {
					t.Fatal("query must be scoped, bounded and have a deadline")
				}
				return tc.runs, tc.err
			})
			res := httptest.NewRecorder()
			h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/runs", nil))
			if body := res.Body.String(); res.Code != tc.status || !strings.Contains(body, tc.want) || strings.Contains(body, "secret") {
				t.Fatalf("unexpected response %d %s", res.Code, body)
			}
		})
	}
}
