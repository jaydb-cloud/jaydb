package server

import (
	"context"
	"sync"
	"testing"

	"github.com/avivklas/jaydb/pkg/db"
	"github.com/avivklas/jaydb/pkg/errreport"
	"github.com/avivklas/jaydb/pkg/storage/memory"
	"github.com/valyala/fasthttp"
)

func TestServerRecoversPanicAndReports(t *testing.T) {
	prev := errreport.Default()
	t.Cleanup(func() { errreport.SetDefault(prev) })

	var mu sync.Mutex
	var events []errreport.Event
	errreport.SetDefault(errreport.ReporterFunc(func(_ context.Context, ev errreport.Event) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}))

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

	mu.Lock()
	defer mu.Unlock()
	if len(events) == 0 || events[0].Panic == nil {
		t.Fatalf("expected panic event to be reported via errreport, got %+v", events)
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
