package errreport

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestReportErrorAndRecover(t *testing.T) {
	prev := Default()
	t.Cleanup(func() { SetDefault(prev) })

	var mu sync.Mutex
	var got []Event
	SetDefault(ReporterFunc(func(_ context.Context, ev Event) {
		mu.Lock()
		got = append(got, ev)
		mu.Unlock()
	}))

	ReportError(context.Background(), "storage.fs", "list", errors.New("permission denied"), slog.String("path", "x"))

	func() {
		defer Recover(context.Background(), "cluster.mesh", "accept_loop")
		panic("boom")
	}()

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("expected 2 events, got %d", len(got))
	}
	if !got[0].Handled || got[0].Component != "storage.fs" || got[0].Op != "list" {
		t.Errorf("unexpected first event: %+v", got[0])
	}
	if len(got[0].Frames) == 0 {
		t.Errorf("expected captured stack frames on error event")
	}
	if got[1].Handled || got[1].Panic != "boom" || got[1].Component != "cluster.mesh" {
		t.Errorf("unexpected panic event: %+v", got[1])
	}
}

func TestPostHogReporter_SendsValidExceptionPayload(t *testing.T) {
	var mu sync.Mutex
	var received []postHogPayload

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/i/v0/e/" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		var p postHogPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Errorf("decode payload: %v", err)
		}
		mu.Lock()
		received = append(received, p)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	rep := NewPostHogReporter(PostHogConfig{
		APIKey:         "phc_test_token",
		Host:           srv.URL,
		ServiceName:    "jaydb-test",
		ServiceVersion: "v1.0.0",
		Environment:    "test",
		DistinctID:     "node-1",
	})
	if rep == nil {
		t.Fatalf("expected non-nil reporter")
	}

	rep.Report(context.Background(), Event{
		Err:       errors.New("failed with secret jcloud_sec_topsecret123"),
		Component: "server",
		Op:        "handle_put",
		Handled:   true,
		Level:     slog.LevelError,
		Attrs: []slog.Attr{
			slog.String("token", "must-drop"),
			slog.String("key_prefix", "users"),
		},
		Frames: CaptureFrames(1),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rep.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 PostHog event, got %d", len(received))
	}
	ev := received[0]
	if ev.Token != "phc_test_token" || ev.Event != "$exception" {
		t.Errorf("unexpected envelope: token=%q event=%q", ev.Token, ev.Event)
	}
	if _, leaked := ev.Properties["jaydb_token"]; leaked {
		t.Errorf("sensitive attribute token was not stripped")
	}
	if ev.Properties["jaydb_key_prefix"] != "users" {
		t.Errorf("expected jaydb_key_prefix=users, got %v", ev.Properties["jaydb_key_prefix"])
	}
	raw, _ := json.Marshal(ev.Properties["$exception_list"])
	if strings.Contains(string(raw), "topsecret123") {
		t.Errorf("secret leaked in exception value: %s", string(raw))
	}
	if !strings.Contains(string(raw), "jcloud_sec_[REDACTED]") {
		t.Errorf("expected redacted marker in exception value: %s", string(raw))
	}
}

func TestPostHogReporter_RejectsPersonalAPIKey(t *testing.T) {
	if rep := NewPostHogReporter(PostHogConfig{APIKey: "phx_personal"}); rep != nil {
		_ = rep.Close(context.Background())
		t.Fatalf("expected phx_ key to disable reporter")
	}
}
