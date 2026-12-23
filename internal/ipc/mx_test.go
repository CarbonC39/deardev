package ipc

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMXRejectsTaskHeaders(t *testing.T) {
	for _, name := range []string{taskIDHeader, taskTokenHeader, "Authorization"} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/mx", strings.NewReader(`{"action":"send","message":"hello"}`))
			req.Header.Set(name, "credential")
			rec := httptest.NewRecorder()
			NewServer("", &mockHandler{}).routes().ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
			}
		})
	}
}
