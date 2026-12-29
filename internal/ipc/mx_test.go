package ipc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestMXRejectsTaskHeaders(t *testing.T) {
	for _, path := range []string{"/mx", "/mx/watch"} {
		for _, name := range []string{taskIDHeader, taskTokenHeader, "Authorization"} {
			t.Run(path+"_"+name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"action":"send","message":"hello"}`))
				req.Header.Set(name, "credential")
				rec := httptest.NewRecorder()
				NewServer("", &mockHandler{}).routes().ServeHTTP(rec, req)
				if rec.Code != http.StatusUnauthorized {
					t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
				}
			})
		}
	}
}

type watchErrHandler struct {
	*mockHandler
	err error
}

func (h *watchErrHandler) MXWatch(_ context.Context, _ MXRequest, onReady func(), emit func(MXMessage) error) error {
	onReady()
	if err := emit(MXMessage{Seq: 1, Body: "first"}); err != nil {
		return err
	}
	return h.err
}

func TestMXWatchPropagatesPostStartError(t *testing.T) {
	t.Setenv("DEARDEV_TASK_ID", "")
	t.Setenv("DEARDEV_TASK_TOKEN", "")
	sock := filepath.Join(t.TempDir(), "watch.sock")
	srv := NewServer(sock, &watchErrHandler{mockHandler: &mockHandler{}, err: errors.New("db read exploded")})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	var seen []MXMessage
	err := NewClient(sock).MXWatch(ctx, MXRequest{ConnectionID: "c1"}, func(msg MXMessage) error {
		seen = append(seen, msg)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "db read exploded") {
		t.Fatalf("expected post-start watch error, got %v", err)
	}
	if len(seen) != 1 || seen[0].Body != "first" {
		t.Fatalf("seen = %+v", seen)
	}
}

func TestNormalizeMXAskOptions(t *testing.T) {
	options := make([]string, 21)
	for i := range options {
		options[i] = " Selected label "
	}
	got, err := NormalizeMXAskOptions(options[:20])
	if err != nil || len(got) != 20 || got[19] != "Selected label" || options[19] != " Selected label " {
		t.Fatalf("20 options = %v, %v", got, err)
	}
	for _, invalid := range [][]string{options[:1], options, {"valid", "\t"}} {
		if _, err := NormalizeMXAskOptions(invalid); !errors.Is(err, ErrBadRequest) {
			t.Errorf("validation of %v = %v", invalid, err)
		}
	}
}
