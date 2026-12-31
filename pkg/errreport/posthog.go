package errreport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultPostHogHost matches the EU ingestion host used by JayDB Cloud.
	DefaultPostHogHost = "https://eu.i.posthog.com"

	postHogCapturePath = "/i/v0/e/"
	defaultQueueSize   = 256
	defaultBurstSize   = 10
	defaultBurstWindow = 10 * time.Second
)

// PostHogConfig configures the zero-dependency PostHog Error Tracking reporter
// for standalone JayDB deployments.
type PostHogConfig struct {
	APIKey         string
	Host           string
	ServiceName    string
	ServiceVersion string
	Environment    string
	DistinctID     string
	HTTPClient     *http.Client
	QueueSize      int
}

// PostHogReporter asynchronously forwards reported errors and panics as
// PostHog Error Tracking ($exception) events using PostHog's capture API.
//
// Delivery is non-blocking with bounded queueing and per-fingerprint burst
// protection so transient network failures or error storms never block or OOM
// database operations.
type PostHogReporter struct {
	cfg        PostHogConfig
	endpoint   string
	client     *http.Client
	ch         chan postHogPayload
	done       chan struct{}
	closeOnce  sync.Once
	closed     atomic.Bool
	stderr     *log.Logger
	lastErrLog atomic.Int64

	burstMu sync.Mutex
	buckets map[string]*rateBucket
}

type rateBucket struct {
	windowStart time.Time
	count       int
}

type postHogPayload struct {
	Token      string         `json:"token"`
	Event      string         `json:"event"`
	Timestamp  string         `json:"timestamp"`
	Properties map[string]any `json:"properties"`
}

// NewPostHogReporter creates a PostHog Error Tracking reporter. Returns nil
// (disabled) when cfg.APIKey is empty or is a personal API key (phx_*).
func NewPostHogReporter(cfg PostHogConfig) *PostHogReporter {
	stderr := log.New(os.Stderr, "[jaydb-posthog] ", log.LstdFlags)
	key := strings.TrimSpace(cfg.APIKey)
	if key == "" {
		return nil
	}
	if strings.HasPrefix(key, "phx_") {
		stderr.Printf("WARNING: POSTHOG_API_KEY appears to be a personal API key (phx_*); PostHog ingestion requires a project token (phc_*). Disabling error reporting.")
		return nil
	}
	cfg.APIKey = key

	host := strings.TrimRight(strings.TrimSpace(cfg.Host), "/")
	if host == "" {
		host = DefaultPostHogHost
	}
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	cfg.Host = host

	if strings.TrimSpace(cfg.ServiceName) == "" {
		cfg.ServiceName = "jaydb"
	}
	if strings.TrimSpace(cfg.DistinctID) == "" {
		if h, err := os.Hostname(); err == nil && h != "" {
			cfg.DistinctID = cfg.ServiceName + ":" + h
		} else {
			cfg.DistinctID = cfg.ServiceName
		}
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = defaultQueueSize
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}

	r := &PostHogReporter{
		cfg:      cfg,
		endpoint: host + postHogCapturePath,
		client:   client,
		ch:       make(chan postHogPayload, cfg.QueueSize),
		done:     make(chan struct{}),
		stderr:   stderr,
		buckets:  make(map[string]*rateBucket),
	}
	go r.worker()
	return r
}

// NewPostHogReporterFromEnv constructs a PostHogReporter from standard
// environment variables (POSTHOG_API_KEY or POSTHOG_PROJECT_TOKEN,
// POSTHOG_HOST, JAYDB_ENV / ENVIRONMENT). Returns nil if unconfigured or
// explicitly disabled via JAYDB_POSTHOG_ERRORS_DISABLED=true.
func NewPostHogReporterFromEnv(serviceName, serviceVersion string) *PostHogReporter {
	if isTruthy(os.Getenv("JAYDB_POSTHOG_ERRORS_DISABLED")) {
		return nil
	}
	token := strings.TrimSpace(os.Getenv("POSTHOG_API_KEY"))
	if token == "" {
		token = strings.TrimSpace(os.Getenv("POSTHOG_PROJECT_TOKEN"))
	}
	if token == "" {
		return nil
	}
	env := strings.TrimSpace(os.Getenv("JAYDB_ENV"))
	if env == "" {
		env = strings.TrimSpace(os.Getenv("ENVIRONMENT"))
	}
	return NewPostHogReporter(PostHogConfig{
		APIKey:         token,
		Host:           os.Getenv("POSTHOG_HOST"),
		ServiceName:    serviceName,
		ServiceVersion: serviceVersion,
		Environment:    env,
	})
}

// Report enqueues ev as a PostHog $exception event.
func (r *PostHogReporter) Report(_ context.Context, ev Event) {
	if r == nil || r.closed.Load() || (ev.Err == nil && ev.Panic == nil) {
		return
	}
	fingerprint := fmt.Sprintf("%s:%s:%s", ev.Component, ev.Op, errorTypeName(ev))
	if !r.allow(fingerprint, time.Now()) {
		return
	}

	payload := r.buildPayload(ev)
	select {
	case r.ch <- payload:
	default:
		r.logThrottled("dropping $exception event: queue full (component=%s op=%s)", ev.Component, ev.Op)
	}
}

// Close flushes queued exception events until ctx expires or the queue drains.
func (r *PostHogReporter) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		close(r.ch)
	})
	if ctx == nil {
		<-r.done
		return nil
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *PostHogReporter) buildPayload(ev Event) postHogPayload {
	ts := ev.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	errMsg := ""
	if ev.Err != nil {
		errMsg = ev.Err.Error()
	} else if ev.Panic != nil {
		errMsg = fmt.Sprintf("%v", ev.Panic)
	}

	frames := make([]map[string]any, 0, len(ev.Frames))
	for _, fr := range ev.Frames {
		frameObj := map[string]any{
			"platform": "custom",
			"lang":     "go",
			"function": fr.Function,
			"resolved": true,
			"in_app":   fr.InApp,
		}
		if fr.Filename != "" {
			frameObj["filename"] = fr.Filename
		}
		if fr.Lineno > 0 {
			frameObj["lineno"] = fr.Lineno
		}
		if fr.Module != "" {
			frameObj["module"] = fr.Module
		}
		frames = append(frames, frameObj)
	}

	excItem := map[string]any{
		"type":  errorTypeName(ev),
		"value": redactSecretSubstrings(errMsg),
		"mechanism": map[string]any{
			"handled":   ev.Handled,
			"synthetic": false,
		},
	}
	if len(frames) > 0 {
		excItem["stacktrace"] = map[string]any{
			"type":   "raw",
			"frames": frames,
		}
	}

	level := "error"
	if ev.Panic != nil {
		level = "fatal"
	} else if ev.Level < slog.LevelError {
		level = "warning"
	}

	props := map[string]any{
		"distinct_id":      r.cfg.DistinctID,
		"$lib":             "jaydb-errreport",
		"$exception_list":  []map[string]any{excItem},
		"$exception_level": level,
		"service_name":     r.cfg.ServiceName,
		"component":        ev.Component,
		"op":               ev.Op,
	}
	if r.cfg.ServiceVersion != "" {
		props["service_version"] = r.cfg.ServiceVersion
	}
	if r.cfg.Environment != "" {
		props["environment"] = r.cfg.Environment
	}
	for _, attr := range ev.Attrs {
		if attr.Key == "" || isSensitiveKey(attr.Key) {
			continue
		}
		val := attr.Value.Resolve().String()
		props["jaydb_"+attr.Key] = redactSecretSubstrings(val)
	}

	return postHogPayload{
		Token:      r.cfg.APIKey,
		Event:      "$exception",
		Timestamp:  ts.UTC().Format(time.RFC3339Nano),
		Properties: props,
	}
}

func (r *PostHogReporter) worker() {
	defer close(r.done)
	defer func() {
		if rec := recover(); rec != nil {
			r.stderr.Printf("PANIC in PostHog error reporter worker: %v", rec)
		}
	}()
	for payload := range r.ch {
		r.send(payload)
	}
}

func (r *PostHogReporter) send(payload postHogPayload) {
	body, err := json.Marshal(payload)
	if err != nil {
		r.logThrottled("marshal $exception failed: %v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, bytes.NewReader(body))
	if err != nil {
		r.logThrottled("build PostHog request failed: %v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := r.client.Do(req)
	if err != nil {
		r.logThrottled("send $exception failed: %v", err)
		return
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 300 {
		r.logThrottled("PostHog capture rejected $exception: HTTP %d", resp.StatusCode)
	}
}

func (r *PostHogReporter) allow(key string, now time.Time) bool {
	r.burstMu.Lock()
	defer r.burstMu.Unlock()

	if len(r.buckets) > 1024 {
		for k, b := range r.buckets {
			if now.Sub(b.windowStart) > defaultBurstWindow {
				delete(r.buckets, k)
			}
		}
	}
	b, ok := r.buckets[key]
	if !ok || now.Sub(b.windowStart) >= defaultBurstWindow {
		r.buckets[key] = &rateBucket{windowStart: now, count: 1}
		return true
	}
	if b.count >= defaultBurstSize {
		return false
	}
	b.count++
	return true
}

func (r *PostHogReporter) logThrottled(format string, args ...any) {
	now := time.Now().UnixNano()
	prev := r.lastErrLog.Load()
	if now-prev < int64(30*time.Second) {
		return
	}
	if r.lastErrLog.CompareAndSwap(prev, now) {
		r.stderr.Printf(format, args...)
	}
}

func isSensitiveKey(k string) bool {
	lower := strings.ToLower(k)
	for _, needle := range []string{"secret", "token", "password", "authorization", "api_key", "apikey", "cookie"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func redactSecretSubstrings(s string) string {
	const marker = "[REDACTED]"
	for _, prefix := range []string{"jcloud_sec_", "phc_", "phx_", "phs_", "sess_", "Bearer "} {
		pos := 0
		for pos < len(s) {
			rel := strings.Index(s[pos:], prefix)
			if rel < 0 {
				break
			}
			idx := pos + rel
			end := idx + len(prefix)
			for end < len(s) && !strings.ContainsRune(" \t\r\n\"',;)}]", rune(s[end])) {
				end++
			}
			replacement := prefix + marker
			s = s[:idx] + replacement + s[end:]
			pos = idx + len(replacement)
		}
	}
	return s
}

func isTruthy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}
