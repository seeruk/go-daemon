package httpdaemon

import (
	"context"
	"errors"
	"net"
	"net/http"

	"github.com/seeruk/go-daemon"
)

// ListenFunc creates the listener that the server will serve on. It is called by Initialize with the
// network and the address the routine should listen on. Its signature matches that of
// (*net.ListenConfig).Listen, so a configured net.ListenConfig's Listen method can be used directly.
type ListenFunc func(ctx context.Context, network, address string) (net.Listener, error)

// DefaultListenFunc is the ListenFunc used by a Routine if none is provided. It can be wrapped by a
// custom ListenFunc that only wants to modify the default behaviour, e.g. by wrapping the listener.
func DefaultListenFunc(ctx context.Context, network, address string) (net.Listener, error) {
	var lc net.ListenConfig
	return lc.Listen(ctx, network, address)
}

// Option is a function that is used to configure an HTTP server Routine.
type Option func(*Routine)

// WithListenFunc sets the function used to create the server's listener when the routine is
// initialized. By default, DefaultListenFunc is used.
func WithListenFunc(fn ListenFunc) Option {
	return func(r *Routine) {
		r.listen = fn
	}
}

// OnServe sets the callback to be called when the server is starting to listen. The callback will
// be called with the listener and server, so information can be pulled from them.
func OnServe(cb func(net.Listener, *http.Server)) Option {
	return func(r *Routine) {
		r.onServe = cb
	}
}

// OnStop sets the callback to be called when the server has stopped. The callback will be called
// with the listener, server, and error that caused the server to stop.
func OnStop(cb func(net.Listener, *http.Server, error)) Option {
	return func(r *Routine) {
		r.onStop = cb
	}
}

// Routine is a routine for building HTTP server daemons. For simple servers, you can pass in your
// configured http.Server instance, and it will handle appropriately starting and gracefully
// stopping the server as needed.
type Routine struct {
	listener net.Listener
	server   *http.Server
	listen   ListenFunc
	serve    func(net.Listener, *http.Server) error

	onServe func(net.Listener, *http.Server)
	onStop  func(net.Listener, *http.Server, error)
}

// NewRoutine returns a new Routine instance for an HTTP server without TLS support.
func NewRoutine(server *http.Server, opts ...Option) *Routine {
	r := &Routine{
		server: server,
		listen: DefaultListenFunc,
		serve: func(l net.Listener, s *http.Server) error {
			return s.Serve(l)
		},
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// NewRoutineWithTLS returns a new Routine instance for an HTTP server with TLS support.
func NewRoutineWithTLS(server *http.Server, certFile, keyFile string, opts ...Option) *Routine {
	r := &Routine{
		server: server,
		listen: DefaultListenFunc,
		serve: func(l net.Listener, s *http.Server) error {
			return s.ServeTLS(l, certFile, keyFile)
		},
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Initialize attempts to bind to the address requested on the server provided to this routine,
// using the routine's ListenFunc.
func (r *Routine) Initialize(ctx context.Context) error {
	if r.server == nil {
		panic("httpdaemon: nil server")
	}
	if r.listen == nil {
		panic("httpdaemon: nil listen func")
	}

	addr := r.server.Addr
	if addr == "" {
		addr = ":http"
	}

	listener, err := r.listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}

	r.listener = listener
	return nil
}

// Run attempts to start serving connections.
func (r *Routine) Run(ctx context.Context) (err error) {
	if r.listener == nil {
		panic("httpdaemon: routine not initialized")
	}

	forceCtx, ok := daemon.ForceShutdownContextFromContext(ctx)
	if !ok {
		panic("httpdaemon: force shutdown context not set on context")
	}

	if r.onServe != nil {
		r.onServe(r.listener, r.server)
	}

	defer func() {
		if r.onStop != nil {
			r.onStop(r.listener, r.server, err)
		}
	}()

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.serve(r.listener, r.server)
	}()

	select {
	case err = <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return daemon.ErrAlreadyStopped
		}
		return err

	case <-ctx.Done():
		shutdownErrCh := make(chan error, 1)
		go func() {
			// In-flight requests can block this forever, depending on how the server / it's
			// handlers are configured. We call it in a goroutine so that we can force a close, as
			// signalled by the "force shutdown context" provided on the context passed to Run.
			shutdownErrCh <- r.server.Shutdown(context.Background())
		}()

		select {
		case err = <-shutdownErrCh:
			return shutdownError(ctx, err, <-errCh)

		case <-forceCtx.Done():
			closeErr := r.server.Close()
			return shutdownError(ctx, closeErr, <-shutdownErrCh, <-errCh)
		}
	}
}

func shutdownError(ctx context.Context, errs ...error) error {
	var out error
	for _, err := range errs {
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			continue
		}
		out = errors.Join(out, err)
	}
	if out != nil {
		return out
	}
	return ctx.Err()
}
