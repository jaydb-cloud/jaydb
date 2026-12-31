package server

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/avivklas/jaydb/pkg/db"
	"github.com/avivklas/jaydb/pkg/storage/memory"
	"github.com/valyala/fasthttp"
)

func TestServerRecoversPanicAndLogs(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })

	var logBuf bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelError})))

	database, err := db.Open(db.Options{Storage: memory.NewDriver()})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	srv, err := NewServer(Options{
		DB: database,
		Middleware: func(next fasthttp.RequestHandler) fasthttp.RequestHandler {
			return func(ctx *fasthttp.RequestCtx) {
				next(ctx)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Trigger panic via nil DB swap on a dedicated server instance after construction.
	srv.db = nil
	var reqCtx fasthttp.RequestCtx
	reqCtx.Request.Header.SetMethod(fasthttp.MethodGet)
	reqCtx.Request.SetRequestURI("/v1/kv/somekey")

	srv.HandleRequest(&reqCtx)

	if got := reqCtx.Response.StatusCode(); got != fasthttp.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", got)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "panic in HTTP handler") || !strings.Contains(logged, "stack=") {
		t.Fatalf("expected panic to be logged via slog with stack trace, got: %q", logged)
	}
}

func TestServerConditionalPutMissingKeyReturns412(t *testing.T) {
	database, err := db.Open(db.Options{Storage: memory.NewDriver()})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	srv, err := NewServer(Options{DB: database})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	var reqCtx fasthttp.RequestCtx
	reqCtx.Request.Header.SetMethod(fasthttp.MethodPut)
	reqCtx.Request.SetRequestURI("/v1/kv/does-not-exist")
	reqCtx.Request.Header.Set("If-Match", `"stale-etag"`)
	reqCtx.Request.SetBodyString(`{"ok":true}`)

	srv.HandleRequest(&reqCtx)

	if got := reqCtx.Response.StatusCode(); got != fasthttp.StatusPreconditionFailed {
		t.Fatalf("status = %d, want 412 (body=%q)", got, string(reqCtx.Response.Body()))
	}
}
