// Package errreport provides structured error and panic reporting for JayDB.
//
// By default every reported error or recovered panic is emitted via
// slog.Default() so background, cleanup, and fallback failures are never
// silenced. Applications embedding JayDB (or standalone JayDB servers) can
// install a custom Reporter via SetDefault — including the built-in
// PostHogReporter for PostHog Error Tracking ($exception events).
package errreport

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
)

// StackFrame is a single resolved Go stack frame suitable for structured logs
// and PostHog Error Tracking ($exception_list[].stacktrace.frames).
type StackFrame struct {
	Function string `json:"function"`
	Filename string `json:"filename,omitempty"`
	Lineno   int    `json:"lineno,omitempty"`
	Module   string `json:"module,omitempty"`
	InApp    bool   `json:"in_app"`
}

// Event describes an error or recovered panic captured inside JayDB.
type Event struct {
	Err       error
	Panic     any
	Component string
	Op        string
	Handled   bool
	Level     slog.Level
	Attrs     []slog.Attr
	Frames    []StackFrame
	Timestamp time.Time
}

// Reporter consumes error and panic events. Implementations must be safe for
// concurrent use and must never panic.
type Reporter interface {
	Report(ctx context.Context, ev Event)
}

// ReporterFunc adapts a function to the Reporter interface.
type ReporterFunc func(ctx context.Context, ev Event)

// Report implements Reporter.
func (f ReporterFunc) Report(ctx context.Context, ev Event) {
	if f != nil {
		f(ctx, ev)
	}
}

var defaultReporter atomic.Pointer[Reporter]

func init() {
	var r Reporter = SlogReporter{}
	defaultReporter.Store(&r)
}

// SetDefault replaces the process-wide default Reporter. Passing nil restores
// the default SlogReporter.
func SetDefault(r Reporter) {
	if r == nil {
		r = SlogReporter{}
	}
	defaultReporter.Store(&r)
}

// Default returns the current process-wide Reporter.
func Default() Reporter {
	if p := defaultReporter.Load(); p != nil && *p != nil {
		return *p
	}
	return SlogReporter{}
}

// Report sends ev to the active default Reporter, filling in Timestamp, Level,
// Err (from Panic), and stack Frames when omitted.
func Report(ctx context.Context, ev Event) {
	if ev.Err == nil && ev.Panic == nil {
		return
	}
	if ev.Err == nil && ev.Panic != nil {
		ev.Err = panicToError(ev.Panic)
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	if ev.Level == 0 {
		ev.Level = slog.LevelError
	}
	if len(ev.Frames) == 0 {
		ev.Frames = CaptureFrames(3)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	Default().Report(ctx, ev)
}

// ReportError reports a handled error for component/op. Nil errors are ignored.
func ReportError(ctx context.Context, component, op string, err error, attrs ...slog.Attr) {
	if err == nil {
		return
	}
	Report(ctx, Event{
		Err:       err,
		Component: component,
		Op:        op,
		Handled:   true,
		Level:     slog.LevelError,
		Attrs:     attrs,
		Frames:    CaptureFrames(3),
		Timestamp: time.Now().UTC(),
	})
}

// ReportWarning reports a non-fatal warning error for component/op. Nil errors
// are ignored.
func ReportWarning(ctx context.Context, component, op string, err error, attrs ...slog.Attr) {
	if err == nil {
		return
	}
	Report(ctx, Event{
		Err:       err,
		Component: component,
		Op:        op,
		Handled:   true,
		Level:     slog.LevelWarn,
		Attrs:     attrs,
		Frames:    CaptureFrames(3),
		Timestamp: time.Now().UTC(),
	})
}

// ReportPanic reports a recovered panic value with Handled=false.
func ReportPanic(ctx context.Context, component, op string, recovered any, attrs ...slog.Attr) {
	if recovered == nil {
		return
	}
	Report(ctx, Event{
		Err:       panicToError(recovered),
		Panic:     recovered,
		Component: component,
		Op:        op,
		Handled:   false,
		Level:     slog.LevelError,
		Attrs:     attrs,
		Frames:    CaptureFrames(3),
		Timestamp: time.Now().UTC(),
	})
}

// Recover is designed to be deferred at the top of background goroutines:
//
//	defer errreport.Recover(ctx, "cluster.mesh", "accept_loop")
func Recover(ctx context.Context, component, op string, attrs ...slog.Attr) {
	if r := recover(); r != nil {
		Report(ctx, Event{
			Err:       panicToError(r),
			Panic:     r,
			Component: component,
			Op:        op,
			Handled:   false,
			Level:     slog.LevelError,
			Attrs:     attrs,
			Frames:    CaptureFrames(3),
			Timestamp: time.Now().UTC(),
		})
	}
}

// SlogReporter emits events to slog.Default() (or Logger if non-nil).
type SlogReporter struct {
	Logger *slog.Logger
}

// Report writes a structured slog record for ev.
func (s SlogReporter) Report(ctx context.Context, ev Event) {
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	attrs := make([]slog.Attr, 0, len(ev.Attrs)+5)
	if ev.Component != "" {
		attrs = append(attrs, slog.String("component", ev.Component))
	}
	if ev.Op != "" {
		attrs = append(attrs, slog.String("op", ev.Op))
	}
	attrs = append(attrs, slog.Bool("handled", ev.Handled))
	if ev.Err != nil {
		attrs = append(attrs, slog.String("error", ev.Err.Error()))
	}
	if ev.Panic != nil {
		attrs = append(attrs, slog.String("panic", fmt.Sprintf("%v", ev.Panic)))
	}
	if len(ev.Frames) > 0 {
		attrs = append(attrs, slog.String("caller", fmt.Sprintf("%s:%d", ev.Frames[0].Filename, ev.Frames[0].Lineno)))
	}
	attrs = append(attrs, ev.Attrs...)

	msg := "jaydb error"
	if ev.Panic != nil {
		msg = "jaydb panic recovered"
	}
	if ev.Component != "" && ev.Op != "" {
		if ev.Panic != nil {
			msg = fmt.Sprintf("[%s] PANIC in %s", ev.Component, ev.Op)
		} else {
			msg = fmt.Sprintf("[%s] ERROR in %s", ev.Component, ev.Op)
		}
	}
	logger.LogAttrs(ctx, ev.Level, msg, attrs...)
}

// MultiReporter fans each event out to all non-nil reporters in order.
func MultiReporter(reporters ...Reporter) Reporter {
	filtered := make([]Reporter, 0, len(reporters))
	for _, r := range reporters {
		if r != nil {
			filtered = append(filtered, r)
		}
	}
	return ReporterFunc(func(ctx context.Context, ev Event) {
		for _, r := range filtered {
			r.Report(ctx, ev)
		}
	})
}

// CaptureFrames resolves up to 32 stack frames starting after skip frames.
func CaptureFrames(skip int) []StackFrame {
	var pcs [32]uintptr
	n := runtime.Callers(skip, pcs[:])
	if n == 0 {
		return nil
	}
	framesIter := runtime.CallersFrames(pcs[:n])
	frames := make([]StackFrame, 0, n)
	for {
		fr, more := framesIter.Next()
		if fr.Function != "" && !strings.HasPrefix(fr.Function, "runtime.") {
			module, fn := splitModuleAndFunc(fr.Function)
			frames = append(frames, StackFrame{
				Function: fn,
				Filename: fr.File,
				Lineno:   fr.Line,
				Module:   module,
				InApp:    strings.Contains(fr.Function, "github.com/avivklas/jaydb"),
			})
		}
		if !more {
			break
		}
	}
	return frames
}

func splitModuleAndFunc(full string) (module, fn string) {
	lastSlash := strings.LastIndex(full, "/")
	searchStart := 0
	if lastSlash >= 0 {
		searchStart = lastSlash + 1
	}
	dot := strings.Index(full[searchStart:], ".")
	if dot < 0 {
		return "", full
	}
	splitIdx := searchStart + dot
	return full[:splitIdx], full[splitIdx+1:]
}

func panicToError(r any) error {
	if err, ok := r.(error); ok {
		return fmt.Errorf("panic: %w", err)
	}
	return fmt.Errorf("panic: %v", r)
}

func errorTypeName(ev Event) string {
	if ev.Panic != nil {
		return "Panic"
	}
	if ev.Err == nil {
		return "Error"
	}
	t := reflect.TypeOf(ev.Err)
	if t == nil {
		return "Error"
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	name := t.String()
	if name == "" || name == "errors.errorString" || name == "fmt.wrapError" {
		if ev.Component != "" {
			return ev.Component + ".Error"
		}
		return "Error"
	}
	return name
}
