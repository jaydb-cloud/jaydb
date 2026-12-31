package server

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"strings"
	"time"

	"github.com/avivklas/jaydb/pkg/cluster"
	"github.com/avivklas/jaydb/pkg/db"
	"github.com/avivklas/jaydb/pkg/metrics"
	"github.com/avivklas/jaydb/pkg/sharding"
	"github.com/avivklas/jaydb/pkg/storage"
	"github.com/avivklas/jaydb/pkg/storage/fs"
	"github.com/avivklas/jaydb/pkg/storage/s3"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpadaptor"
)

// Server encapsulates the FastHTTP server wrapper around the embedded DB engine.
type Server struct {
	db          db.DB
	ring        *sharding.Ring
	nodeAddr    string
	namespace   string
	authToken   string
	middleware  func(fasthttp.RequestHandler) fasthttp.RequestHandler
	clusterNode *cluster.Node
	listener    net.Listener
	httpServer  *fasthttp.Server
}

// Options configures the server instance.
type Options struct {
	DB          db.DB
	Ring        *sharding.Ring // Partition ring for cluster key distribution.
	NodeAddr    string         // Address of this node (defaults to ClusterNode.SelfMeshAddr()).
	ClusterNode *cluster.Node  // Cluster mesh node for inter-node query forwarding.
	Namespace   string         // Optional namespace for inter-query mesh routing (defaults to DB.Namespace() if implemented).
	AuthToken   string         // Optional bearer token required on all endpoints except /v1/health.
	Middleware  func(fasthttp.RequestHandler) fasthttp.RequestHandler
}

// NewServer initializes a new FastHTTP server wrapping the embedded DB.
func NewServer(opts Options) (*Server, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("server: embedded DB instance is required")
	}

	clusterNode := opts.ClusterNode
	if clusterNode == nil {
		if cnp, ok := opts.DB.(interface{ ClusterNode() *cluster.Node }); ok {
			clusterNode = cnp.ClusterNode()
		}
	}

	ring := opts.Ring
	if ring == nil && clusterNode != nil {
		ring = clusterNode.Ring()
	}

	nodeAddr := opts.NodeAddr
	if nodeAddr == "" && clusterNode != nil {
		nodeAddr = clusterNode.SelfMeshAddr()
	}

	namespace := opts.Namespace
	if namespace == "" {
		if nsp, ok := opts.DB.(interface{ Namespace() string }); ok {
			namespace = nsp.Namespace()
		}
	}

	return &Server{
		db:          opts.DB,
		ring:        ring,
		nodeAddr:    nodeAddr,
		namespace:   namespace,
		authToken:   opts.AuthToken,
		middleware:  opts.Middleware,
		clusterNode: clusterNode,
	}, nil
}

func normalizeMethodLabel(method string) string {
	switch method {
	case fasthttp.MethodGet, fasthttp.MethodPut, fasthttp.MethodDelete,
		fasthttp.MethodHead, fasthttp.MethodPost, fasthttp.MethodOptions:
		return method
	default:
		return "OTHER"
	}
}

func validateKeyOrPrefix(s string, allowEmpty bool) string {
	if s == "" {
		if allowEmpty {
			return ""
		}
		return "key path is required"
	}
	if len(s) > 1024 {
		return "key path too long (max 1024 bytes)"
	}
	if strings.ContainsRune(s, '\\') {
		return "key contains invalid characters"
	}
	for _, ch := range s {
		if ch < 32 || ch == 127 {
			return "key contains invalid characters"
		}
	}
	for _, seg := range strings.Split(s, "/") {
		if seg == ".." || seg == "." {
			return "key contains invalid path segment"
		}
	}
	return ""
}

// HandleRequest is the main FastHTTP request handler.
func (s *Server) HandleRequest(ctx *fasthttp.RequestCtx) {
	if s.middleware != nil {
		s.middleware(s.handleRequestInner)(ctx)
		return
	}
	s.handleRequestInner(ctx)
}

func (s *Server) handleRequestInner(ctx *fasthttp.RequestCtx) {
	start := time.Now()
	path := string(ctx.Path())
	method := normalizeMethodLabel(string(ctx.Method()))

	ctx.Response.Header.Set("X-Content-Type-Options", "nosniff")

	// Defer metrics recording (runs after panic recovery sets 500 status)
	defer func() {
		duration := time.Since(start).Seconds()
		status := fmt.Sprintf("%d", ctx.Response.StatusCode())
		pathPrefix := s.getPathPrefix(path)
		reqSize := len(ctx.PostBody())
		respSize := len(ctx.Response.Body())

		metrics.RecordHTTPRequest(method, pathPrefix, status, duration, reqSize, respSize)
	}()

	// Recover panics so a bad handler/middleware/driver cannot crash the FastHTTP worker/process.
	defer func() {
		if r := recover(); r != nil {
			slog.Error("jaydb server: panic in HTTP handler",
				"component", "server",
				"op", "handle_request",
				"method", method,
				"path_prefix", s.getPathPrefix(path),
				"panic", r,
				"stack", string(debug.Stack()))
			ctx.Error("internal server error", fasthttp.StatusInternalServerError)
		}
	}()

	if path == "/v1/health" {
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetContentType("application/json")
		_, _ = ctx.WriteString(`{"status":"ok"}`)
		return
	}

	if s.authToken != "" {
		authHdr := string(ctx.Request.Header.Peek("Authorization"))
		const bearer = "Bearer "
		if !strings.HasPrefix(authHdr, bearer) ||
			subtle.ConstantTimeCompare([]byte(authHdr[len(bearer):]), []byte(s.authToken)) != 1 {
			ctx.Response.Header.Set("WWW-Authenticate", "Bearer")
			ctx.Error("unauthorized", fasthttp.StatusUnauthorized)
			return
		}
	}

	// Prometheus metrics endpoint
	if path == "/metrics" {
		promHandler := fasthttpadaptor.NewFastHTTPHandler(promhttp.Handler())
		promHandler(ctx)
		return
	}

	if strings.HasPrefix(path, "/v1/kv/") {
		key := strings.TrimPrefix(path, "/v1/kv/")
		if errMsg := validateKeyOrPrefix(key, false); errMsg != "" {
			ctx.Error(errMsg, fasthttp.StatusBadRequest)
			return
		}

		// Inter-node forwarding check via TCP cluster mesh
		if s.clusterNode != nil && s.ring != nil {
			targetNode := s.ring.GetNode(key)
			selfAddr := s.clusterNode.SelfMeshAddr()
			if targetNode != "" && targetNode != selfAddr {
				s.forwardViaMesh(ctx, targetNode, key)
				return
			}
		}

		switch string(ctx.Method()) {
		case fasthttp.MethodGet:
			s.handleGet(ctx, key)
		case fasthttp.MethodPut:
			s.handlePut(ctx, key)
		case fasthttp.MethodDelete:
			s.handleDelete(ctx, key)
		default:
			ctx.Error("method not allowed", fasthttp.StatusMethodNotAllowed)
		}
		return
	}

	if strings.HasPrefix(path, "/v1/list/") {
		if string(ctx.Method()) != fasthttp.MethodGet {
			ctx.Error("method not allowed", fasthttp.StatusMethodNotAllowed)
			return
		}
		prefix := strings.TrimPrefix(path, "/v1/list/")
		if errMsg := validateKeyOrPrefix(prefix, true); errMsg != "" {
			ctx.Error(errMsg, fasthttp.StatusBadRequest)
			return
		}
		s.handleList(ctx, prefix)
		return
	}

	ctx.Error("not found", fasthttp.StatusNotFound)
}

// getPathPrefix extracts the path prefix for metrics labeling
func (s *Server) getPathPrefix(path string) string {
	if path == "/metrics" {
		return "/metrics"
	}
	if path == "/v1/health" {
		return "/v1/health"
	}
	if strings.HasPrefix(path, "/v1/kv/") {
		return "/v1/kv"
	}
	if strings.HasPrefix(path, "/v1/list/") {
		return "/v1/list"
	}
	return "unknown"
}

func (s *Server) forwardViaMesh(ctx *fasthttp.RequestCtx, targetNode string, key string) {
	reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch string(ctx.Method()) {
	case fasthttp.MethodGet:
		s.forwardGetViaMesh(ctx, reqCtx, targetNode, key)
	case fasthttp.MethodPut:
		s.forwardPutViaMesh(ctx, reqCtx, targetNode, key)
	case fasthttp.MethodDelete:
		s.forwardDeleteViaMesh(ctx, reqCtx, targetNode, key)
	default:
		ctx.Error("method not allowed", fasthttp.StatusMethodNotAllowed)
	}
}

func (s *Server) forwardGetViaMesh(ctx *fasthttp.RequestCtx, reqCtx context.Context, targetNode, key string) {
	start := time.Now()
	resp, err := s.clusterNode.ExecuteInterQuery(reqCtx, targetNode, cluster.InterQueryReq{
		Namespace: s.namespace,
		Op:        cluster.OpGet,
		Key:       key,
	})
	duration := time.Since(start).Seconds()

	if err != nil {
		metrics.RecordDBOperation("get", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward get failed",
			"component", "server",
			"op", "forward_get",
			"target_node", targetNode,
			"error", err)
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Error("mesh forward timeout", fasthttp.StatusGatewayTimeout)
			return
		}
		ctx.Error("mesh forward error", fasthttp.StatusBadGateway)
		return
	}
	if resp.Err != "" {
		if resp.Err == storage.ErrNotFound.Error() {
			metrics.RecordDBOperation("get", "not_found", duration)
			ctx.Error("document not found", fasthttp.StatusNotFound)
			return
		}
		metrics.RecordDBOperation("get", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward get peer error",
			"component", "server",
			"op", "forward_get",
			"target_node", targetNode,
			"error", resp.Err)
		ctx.Error("internal storage error", fasthttp.StatusInternalServerError)
		return
	}
	if resp.Object == nil {
		metrics.RecordDBOperation("get", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward get returned incomplete response",
			"component", "server",
			"op", "forward_get",
			"target_node", targetNode,
			"error", cluster.ErrIncompleteResponse)
		ctx.Error("mesh peer returned incomplete response", fasthttp.StatusBadGateway)
		return
	}

	metrics.RecordDBOperation("get", "success", duration)
	metrics.ObserveObjectSize(len(resp.Object.Value))

	ctx.Response.Header.Set("ETag", resp.Object.ETag)
	ctx.SetContentType("application/json")
	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.SetBody(resp.Object.Value)
}

func (s *Server) forwardPutViaMesh(ctx *fasthttp.RequestCtx, reqCtx context.Context, targetNode, key string) {
	body := ctx.PostBody()
	if len(body) == 0 {
		ctx.Error("request body is required", fasthttp.StatusBadRequest)
		return
	}
	const maxBodySize = 10 * 1024 * 1024
	if len(body) > maxBodySize {
		ctx.Error("request body too large (max 10MB)", fasthttp.StatusRequestEntityTooLarge)
		return
	}

	ifMatch := string(ctx.Request.Header.Peek("If-Match"))
	ifNoneMatch := string(ctx.Request.Header.Peek("If-None-Match"))

	expectedETag := ifMatch
	if ifNoneMatch == "*" {
		expectedETag = storage.MatchAnyETag
	}

	start := time.Now()
	resp, err := s.clusterNode.ExecuteInterQuery(reqCtx, targetNode, cluster.InterQueryReq{
		Namespace:    s.namespace,
		Op:           cluster.OpPut,
		Key:          key,
		Value:        body,
		ExpectedETag: expectedETag,
	})
	duration := time.Since(start).Seconds()

	if err != nil {
		metrics.RecordDBOperation("put", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward put failed",
			"component", "server",
			"op", "forward_put",
			"target_node", targetNode,
			"error", err)
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Error("mesh forward timeout", fasthttp.StatusGatewayTimeout)
			return
		}
		ctx.Error("mesh forward error", fasthttp.StatusBadGateway)
		return
	}
	if resp.Err != "" {
		if resp.Err == storage.ErrVersionMismatch.Error() || resp.Err == storage.ErrAlreadyExists.Error() ||
			(expectedETag != "" && resp.Err == storage.ErrNotFound.Error()) {
			metrics.CASConflicts.WithLabelValues("put").Inc()
			metrics.RecordDBOperation("put", "cas_conflict", duration)
			ctx.Error("CAS precondition failed: "+resp.Err, fasthttp.StatusPreconditionFailed)
			return
		}
		metrics.RecordDBOperation("put", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward put peer error",
			"component", "server",
			"op", "forward_put",
			"target_node", targetNode,
			"error", resp.Err)
		ctx.Error("internal storage error", fasthttp.StatusInternalServerError)
		return
	}
	if resp.Object == nil {
		metrics.RecordDBOperation("put", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward put returned incomplete response",
			"component", "server",
			"op", "forward_put",
			"target_node", targetNode,
			"error", cluster.ErrIncompleteResponse)
		ctx.Error("put returned no object", fasthttp.StatusBadGateway)
		return
	}

	meta := db.Meta{
		Key:     resp.Object.Key,
		ETag:    resp.Object.ETag,
		ModTime: resp.Object.ModTime,
	}
	respBody, err := json.Marshal(meta)
	if err != nil {
		metrics.RecordDBOperation("put", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: failed to encode forward put response",
			"component", "server",
			"op", "forward_put_marshal",
			"error", err)
		ctx.Error("failed to encode response", fasthttp.StatusInternalServerError)
		return
	}

	metrics.RecordDBOperation("put", "success", duration)
	metrics.ObserveObjectSize(len(body))

	ctx.Response.Header.Set("ETag", resp.Object.ETag)
	ctx.SetContentType("application/json")
	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.SetBody(respBody)
}

func (s *Server) forwardDeleteViaMesh(ctx *fasthttp.RequestCtx, reqCtx context.Context, targetNode, key string) {
	ifMatch := string(ctx.Request.Header.Peek("If-Match"))

	start := time.Now()
	resp, err := s.clusterNode.ExecuteInterQuery(reqCtx, targetNode, cluster.InterQueryReq{
		Namespace:    s.namespace,
		Op:           cluster.OpDelete,
		Key:          key,
		ExpectedETag: ifMatch,
	})
	duration := time.Since(start).Seconds()

	if err != nil {
		metrics.RecordDBOperation("delete", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward delete failed",
			"component", "server",
			"op", "forward_delete",
			"target_node", targetNode,
			"error", err)
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Error("mesh forward timeout", fasthttp.StatusGatewayTimeout)
			return
		}
		ctx.Error("mesh forward error", fasthttp.StatusBadGateway)
		return
	}
	if resp.Err != "" {
		if resp.Err == storage.ErrNotFound.Error() {
			metrics.RecordDBOperation("delete", "not_found", duration)
			ctx.Error("document not found", fasthttp.StatusNotFound)
			return
		}
		if resp.Err == storage.ErrVersionMismatch.Error() {
			metrics.CASConflicts.WithLabelValues("delete").Inc()
			metrics.RecordDBOperation("delete", "cas_conflict", duration)
			ctx.Error("CAS precondition failed", fasthttp.StatusPreconditionFailed)
			return
		}
		metrics.RecordDBOperation("delete", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: mesh forward delete peer error",
			"component", "server",
			"op", "forward_delete",
			"target_node", targetNode,
			"error", resp.Err)
		ctx.Error("internal storage error", fasthttp.StatusInternalServerError)
		return
	}

	metrics.RecordDBOperation("delete", "success", duration)
	ctx.SetStatusCode(fasthttp.StatusNoContent)
}

func (s *Server) handleGet(ctx *fasthttp.RequestCtx, key string) {
	// Use request context with timeout instead of Background()
	reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	var rawData []byte
	meta, err := s.db.Get(reqCtx, key, &rawData)
	duration := time.Since(start).Seconds()

	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			metrics.RecordDBOperation("get", "not_found", duration)
			ctx.Error("document not found", fasthttp.StatusNotFound)
			return
		}
		if isInvalidKeyErr(err) {
			metrics.RecordDBOperation("get", "error", duration)
			ctx.Error("invalid key", fasthttp.StatusBadRequest)
			return
		}
		metrics.RecordDBOperation("get", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: get failed",
			"component", "server",
			"op", "handle_get",
			"error", err)
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Error("storage request timed out", fasthttp.StatusGatewayTimeout)
			return
		}
		ctx.Error("internal storage error", fasthttp.StatusInternalServerError)
		return
	}

	metrics.RecordDBOperation("get", "success", duration)
	metrics.ObserveObjectSize(len(rawData))

	ctx.Response.Header.Set("ETag", meta.ETag)
	ctx.SetContentType("application/json")
	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.SetBody(rawData)
}

func (s *Server) handlePut(ctx *fasthttp.RequestCtx, key string) {
	body := ctx.PostBody()
	if len(body) == 0 {
		ctx.Error("request body is required", fasthttp.StatusBadRequest)
		return
	}

	// Security: Enforce maximum body size (10MB default)
	const maxBodySize = 10 * 1024 * 1024
	if len(body) > maxBodySize {
		ctx.Error("request body too large (max 10MB)", fasthttp.StatusRequestEntityTooLarge)
		return
	}

	// Use request context with timeout
	reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ifMatch := string(ctx.Request.Header.Peek("If-Match"))
	ifNoneMatch := string(ctx.Request.Header.Peek("If-None-Match"))

	var putOpts []db.PutOption
	if ifNoneMatch == "*" {
		putOpts = append(putOpts, db.CreateOnly())
	} else if ifMatch != "" {
		putOpts = append(putOpts, db.WithExpectedETag(ifMatch))
	}

	start := time.Now()
	meta, err := s.db.Put(reqCtx, key, body, putOpts...)
	duration := time.Since(start).Seconds()

	if err != nil {
		if errors.Is(err, storage.ErrVersionMismatch) || errors.Is(err, storage.ErrAlreadyExists) ||
			(ifMatch != "" && errors.Is(err, storage.ErrNotFound)) {
			metrics.CASConflicts.WithLabelValues("put").Inc()
			metrics.RecordDBOperation("put", "cas_conflict", duration)
			ctx.Error("CAS precondition failed: "+err.Error(), fasthttp.StatusPreconditionFailed)
			return
		}
		if isInvalidKeyErr(err) {
			metrics.RecordDBOperation("put", "error", duration)
			ctx.Error("invalid key", fasthttp.StatusBadRequest)
			return
		}
		metrics.RecordDBOperation("put", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: put failed",
			"component", "server",
			"op", "handle_put",
			"error", err)
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Error("storage request timed out", fasthttp.StatusGatewayTimeout)
			return
		}
		ctx.Error("internal storage error", fasthttp.StatusInternalServerError)
		return
	}

	respBody, err := json.Marshal(meta)
	if err != nil {
		metrics.RecordDBOperation("put", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: failed to encode put response",
			"component", "server",
			"op", "handle_put_marshal",
			"error", err)
		ctx.Error("failed to encode response", fasthttp.StatusInternalServerError)
		return
	}

	metrics.RecordDBOperation("put", "success", duration)
	metrics.ObserveObjectSize(len(body))

	ctx.Response.Header.Set("ETag", meta.ETag)
	ctx.SetContentType("application/json")
	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.SetBody(respBody)
}

func (s *Server) handleDelete(ctx *fasthttp.RequestCtx, key string) {
	// Use request context with timeout
	reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ifMatch := string(ctx.Request.Header.Peek("If-Match"))

	var delOpts []db.DeleteOption
	if ifMatch != "" {
		delOpts = append(delOpts, db.WithDeleteExpectedETag(ifMatch))
	}

	start := time.Now()
	err := s.db.Delete(reqCtx, key, delOpts...)
	duration := time.Since(start).Seconds()

	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			metrics.RecordDBOperation("delete", "not_found", duration)
			ctx.Error("document not found", fasthttp.StatusNotFound)
			return
		}
		if errors.Is(err, storage.ErrVersionMismatch) {
			metrics.CASConflicts.WithLabelValues("delete").Inc()
			metrics.RecordDBOperation("delete", "cas_conflict", duration)
			ctx.Error("CAS precondition failed", fasthttp.StatusPreconditionFailed)
			return
		}
		if isInvalidKeyErr(err) {
			metrics.RecordDBOperation("delete", "error", duration)
			ctx.Error("invalid key", fasthttp.StatusBadRequest)
			return
		}
		metrics.RecordDBOperation("delete", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: delete failed",
			"component", "server",
			"op", "handle_delete",
			"error", err)
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Error("storage request timed out", fasthttp.StatusGatewayTimeout)
			return
		}
		ctx.Error("internal storage error", fasthttp.StatusInternalServerError)
		return
	}

	metrics.RecordDBOperation("delete", "success", duration)
	ctx.SetStatusCode(fasthttp.StatusNoContent)
}

func (s *Server) handleList(ctx *fasthttp.RequestCtx, prefix string) {
	// Use request context with timeout
	reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	limit := ctx.QueryArgs().GetUintOrZero("limit")
	if limit == 0 {
		limit = 100
	}

	// Security: Enforce maximum list limit to prevent resource exhaustion
	const maxListLimit = 10000
	if limit > maxListLimit {
		limit = maxListLimit
	}

	start := time.Now()
	items, err := s.db.List(reqCtx, prefix, limit)
	duration := time.Since(start).Seconds()

	if err != nil {
		if isInvalidKeyErr(err) {
			metrics.RecordDBOperation("list", "error", duration)
			ctx.Error("invalid prefix", fasthttp.StatusBadRequest)
			return
		}
		metrics.RecordDBOperation("list", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: list failed",
			"component", "server",
			"op", "handle_list",
			"error", err)
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Error("storage request timed out", fasthttp.StatusGatewayTimeout)
			return
		}
		ctx.Error("internal storage error", fasthttp.StatusInternalServerError)
		return
	}

	buf := new(bytes.Buffer)
	if err := json.NewEncoder(buf).Encode(items); err != nil {
		metrics.RecordDBOperation("list", "error", duration)
		slog.ErrorContext(reqCtx, "jaydb server: failed to encode list response",
			"component", "server",
			"op", "handle_list_encode",
			"error", err)
		ctx.Error("failed to encode response", fasthttp.StatusInternalServerError)
		return
	}

	metrics.RecordDBOperation("list", "success", duration)

	ctx.SetContentType("application/json")
	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.SetBody(buf.Bytes())
}

func isInvalidKeyErr(err error) bool {
	return errors.Is(err, fs.ErrInvalidKey) || errors.Is(err, s3.ErrInvalidKey)
}

// ListenAndServe starts the FastHTTP server on addr.
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.listener = ln
	s.httpServer = &fasthttp.Server{
		Handler:            s.HandleRequest,
		ReadTimeout:        15 * time.Second,
		WriteTimeout:       30 * time.Second,
		IdleTimeout:        60 * time.Second,
		MaxRequestBodySize: 10 * 1024 * 1024,
		Concurrency:        4096,
	}
	return s.httpServer.Serve(ln)
}

// Close gracefully stops the server listener.
func (s *Server) Close() error {
	if s.httpServer != nil {
		return s.httpServer.Shutdown()
	}
	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}
