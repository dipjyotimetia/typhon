package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	workerv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1"
	"github.com/dipjyotimetia/typhon/gen/go/typhon/worker/v1/workerv1connect"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// connectService serves WorkerControlService through ConnectRPC. Connect
// handlers speak the Connect, gRPC and gRPC-Web protocols on one port, so
// grpc-go workers, Connect clients and browsers all reach the same
// Manager. The Manager's methods stay written against grpc-go types; this
// adapter moves request headers into incoming gRPC metadata and gRPC
// status errors into Connect errors (the codes are the same numbers).
type connectService struct {
	workerv1connect.UnimplementedWorkerControlServiceHandler
	m *Manager
}

func (m *Manager) mountConnect(mux *http.ServeMux) {
	limit := m.maxUp
	if limit <= 0 {
		limit = DefaultMaxUploadBytes
	}
	srv := connect.NewServer(validateRequests(nil))
	workerv1connect.RegisterWorkerControlServiceHandler(srv, &connectService{m: m})
	inner := http.NewServeMux()
	connecthttp.Mount(inner, srv, connecthttp.WithReadMaxBytes(limit+uploadEnvelopeBytes))
	mux.Handle("/"+workerv1connect.WorkerControlServiceName+"/", m.guardBodies(inner, limit))
}

// uploadEnvelopeBytes is the room the transport read limit leaves above
// max_upload_bytes for the rest of an UploadEvidence message (run id,
// worker id, fencing token, framing).
const uploadEnvelopeBytes = 64 << 10

// smallRequestBytes bounds a unary request. RegisterWorker, ImportEvidence
// and WatchRun requests are a few hundred bytes.
const smallRequestBytes = 1 << 20

// guardBodies keeps an unauthenticated client from making the controller
// buffer a large request or read a large bundle. UploadEvidence and
// ImportEvidence, the calls that bring a bundle, are authenticated here
// from their headers first and admitted a few at a time; the unary calls
// are held to smallRequestBytes. OpenSession and UploadEvidence check
// their token before they read a message, and each message is still held
// to the Connect read limit.
func (m *Manager) guardBodies(next http.Handler, limit int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workerv1connect.WorkerControlServiceUploadEvidenceProcedure, workerv1connect.WorkerControlServiceImportEvidenceProcedure:
			if !m.headerAuthorized(r.Context(), r.Header, ActionUpload) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, `{"code":"unauthenticated","message":"bad token"}`)
				return
			}
			if r.URL.Path == workerv1connect.WorkerControlServiceImportEvidenceProcedure {
				r.Body = http.MaxBytesReader(w, r.Body, smallRequestBytes)
			} else {
				r.Body = http.MaxBytesReader(w, r.Body, int64(limit)+(1<<20))
			}
			// A bundle is held whole in memory while it is checked, so a
			// fleet uploading at the hard end would hold every bundle at
			// once. Admit a few at a time; the rest wait here, before
			// their bodies are read.
			if m.uploads != nil {
				select {
				case m.uploads <- struct{}{}:
					defer func() { <-m.uploads }()
				case <-r.Context().Done():
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, `{"code":"unavailable","message":"upload queue: client went away"}`)
					return
				}
			}
		case workerv1connect.WorkerControlServiceOpenSessionProcedure:
		default:
			r.Body = http.MaxBytesReader(w, r.Body, smallRequestBytes)
		}
		next.ServeHTTP(w, r)
	})
}

// headerAuthorized is authorizeCtx on raw HTTP headers.
func (m *Manager) headerAuthorized(ctx context.Context, h http.Header, action string) bool {
	md := metadata.MD{}
	for k, vs := range h {
		md[strings.ToLower(k)] = vs
	}
	_, err := m.authorizeCtx(metadata.NewIncomingContext(ctx, md), action)
	return err == nil
}

// incoming copies the Connect request headers into gRPC incoming metadata,
// lower-casing keys as gRPC does.
func incoming(ctx context.Context) context.Context {
	md := metadata.MD{}
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		for k, vs := range info.RequestHeader().All() {
			md[strings.ToLower(k)] = append(md[strings.ToLower(k)], vs...)
		}
	}
	return metadata.NewIncomingContext(ctx, md)
}

func toConnect(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*connect.Error](err); ok {
		return err
	}
	if s, ok := status.FromError(err); ok {
		return connect.NewError(connect.Code(s.Code()), s.Message())
	}
	if errors.Is(err, context.Canceled) {
		return connect.NewError(connect.CodeCanceled, err.Error())
	}
	return connect.NewError(connect.CodeUnknown, err.Error())
}

func (c *connectService) RegisterWorker(ctx context.Context, req *workerv1.RegisterWorkerRequest) (*workerv1.RegisterWorkerResponse, error) {
	res, err := c.m.RegisterWorker(incoming(ctx), req)
	return res, toConnect(err)
}

func (c *connectService) ImportEvidence(ctx context.Context, req *workerv1.ImportEvidenceRequest) (*workerv1.ImportEvidenceResponse, error) {
	res, err := c.m.ImportEvidence(incoming(ctx), req)
	return res, toConnect(err)
}

func (c *connectService) UploadEvidence(ctx context.Context, stream workerv1connect.WorkerControlServiceUploadEvidenceServerStream) (*workerv1.UploadEvidenceResponse, error) {
	res, err := c.m.uploadEvidence(incoming(ctx), stream.Receive)
	return res, toConnect(err)
}

func (c *connectService) OpenSession(ctx context.Context, stream workerv1connect.WorkerControlServiceOpenSessionServerStream) error {
	return toConnect(c.m.OpenSession(&sessionStream{ctx: incoming(ctx), s: stream}))
}

func (c *connectService) WatchRun(ctx context.Context, req *workerv1.WatchRunRequest, stream workerv1connect.WorkerControlServiceWatchRunServerStream) error {
	return toConnect(c.m.watchRun(incoming(ctx), req, stream.Send))
}

// sessionStream presents a Connect bidi stream as the grpc-go server stream
// Manager.OpenSession is written against. Only Context, Send and Recv are
// used.
type sessionStream struct {
	ctx context.Context
	s   workerv1connect.WorkerControlServiceOpenSessionServerStream
}

func (s *sessionStream) Context() context.Context                    { return s.ctx }
func (s *sessionStream) Send(f *workerv1.OpenSessionResponse) error  { return s.s.Send(f) }
func (s *sessionStream) Recv() (*workerv1.OpenSessionRequest, error) { return s.s.Receive() }
func (s *sessionStream) SetHeader(metadata.MD) error                 { return nil }
func (s *sessionStream) SendHeader(metadata.MD) error                { return s.s.SendHeaders() }
func (s *sessionStream) SetTrailer(metadata.MD)                      {}
func (s *sessionStream) SendMsg(m any) error {
	f, ok := m.(*workerv1.OpenSessionResponse)
	if !ok {
		return fmt.Errorf("controller: SendMsg wants *OpenSessionResponse, got %T", m)
	}
	return s.s.Send(f)
}

func (s *sessionStream) RecvMsg(m any) error { return errors.New("controller: RecvMsg unsupported") }
