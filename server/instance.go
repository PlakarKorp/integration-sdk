package server

import (
	"context"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrNotInitialized     = status.Error(codes.FailedPrecondition, "not initialized")
	ErrAlreadyInitialized = status.Error(codes.FailedPrecondition, "already initialized")
)

type instance[T any] struct {
	once sync.Once
	conn atomic.Pointer[T]

	// mu orders acquire against take, so that no call starts once
	// the instance is taken.
	mu    sync.Mutex
	calls map[*call]struct{}
}

// call is a stream handler using the instance.
type call struct {
	ctx  context.Context
	done chan struct{}
}

func (in *instance[T]) init(fn func() (T, error)) (T, error) {
	var (
		conn T
		err  = ErrAlreadyInitialized
	)
	in.once.Do(func() {
		if conn, err = fn(); err == nil {
			in.conn.Store(&conn)
		}
	})
	return conn, err
}

func (in *instance[T]) get() (zero T, err error) {
	if p := in.conn.Load(); p != nil {
		return *p, nil
	}
	return zero, ErrNotInitialized
}

// acquire is get for a stream handler that wait must know about: ctx is
// the stream's context, and release must be called once the handler is
// done with the instance.
func (in *instance[T]) acquire(ctx context.Context) (zero T, release func(), err error) {
	in.mu.Lock()
	defer in.mu.Unlock()

	p := in.conn.Load()
	if p == nil {
		return zero, nil, ErrNotInitialized
	}

	c := &call{ctx: ctx, done: make(chan struct{})}
	if in.calls == nil {
		in.calls = make(map[*call]struct{})
	}
	in.calls[c] = struct{}{}

	return *p, func() {
		in.mu.Lock()
		delete(in.calls, c)
		in.mu.Unlock()
		close(c.done)
	}, nil
}

func (in *instance[T]) take() (zero T, err error) {
	in.mu.Lock()
	p := in.conn.Swap(nil)
	in.mu.Unlock()

	if p != nil {
		return *p, nil
	}
	return zero, ErrNotInitialized
}

// wait blocks until the calls whose client gave up have returned, or ctx
// is done.  A client cancels a stream and closes the plugin right after,
// while the handler may still be cleaning up: closing the instance under
// it would cut that cleanup short.  A call whose stream is still live is
// not waited for: only its client can end it, and the client may be
// waiting for this very close.
func (in *instance[T]) wait(ctx context.Context) error {
	in.mu.Lock()
	var abandoned []*call
	for c := range in.calls {
		if c.ctx.Err() != nil {
			abandoned = append(abandoned, c)
		}
	}
	in.mu.Unlock()

	for _, c := range abandoned {
		select {
		case <-c.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
