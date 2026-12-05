// Run is the agent's OUTBOUND lifecycle: dial out to a host, serve one connection until it ends, then
// reconnect with exponential backoff, forever. This is the piece a relay or a VM daemon needs so the
// guest never has to listen: NAT only forwards connections the guest opens, so the agent dials.
//
// It is transport-agnostic in the same way as Serve: the caller supplies a Dial that returns any
// io.ReadWriter (a TCP conn, a WebSocket pipe, ...). The same Agent is reused across reconnects, so
// jobs started on an earlier connection are still queryable on the next one.

package server

import (
	"context"
	"errors"
	"io"
	"log"
	"time"

	"github.com/easydev-org/agentkit/wire"
)

// Dialer opens one connection to the host. It must honour ctx for cancellation/timeouts.
type Dialer func(ctx context.Context) (io.ReadWriter, error)

// RunOptions tunes Run. Zero values pick the defaults below.
type RunOptions struct {
	// DialTimeout bounds one dial attempt (default 10s).
	DialTimeout time.Duration
	// MinBackoff / MaxBackoff bound the reconnect delay (defaults 1s / 30s).
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// Logf receives lifecycle messages; nil => log.Printf. Pass a no-op to silence it.
	Logf func(format string, args ...any)
}

func (o *RunOptions) fill() {
	if o.DialTimeout <= 0 {
		o.DialTimeout = 10 * time.Second
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = time.Second
	}
	if o.MaxBackoff <= 0 {
		o.MaxBackoff = 30 * time.Second
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
}

// Run dials, serves, and reconnects until ctx is cancelled. It returns ctx.Err() (or a fatal dial
// error, which for an outbound agent means a misconfiguration, not a transient outage).
//
// A connection that ends cleanly (io.EOF) reconnects quietly; any other error is logged. The backoff
// resets to MinBackoff after a successful connect, so a flapping network does not escalate forever.
func (a *Agent) Run(ctx context.Context, dial Dialer, opts RunOptions) error {
	opts.fill()
	backoff := opts.MinBackoff

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		dctx, cancel := context.WithTimeout(ctx, opts.DialTimeout)
		rw, err := dial(dctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			opts.Logf("agentkit: dial failed: %v (retrying in %s)", err, backoff)
			if !sleep(ctx, backoff) {
				return ctx.Err()
			}
			backoff = nextBackoff(backoff, opts.MaxBackoff)
			continue
		}

		backoff = opts.MinBackoff // a successful connect resets the backoff
		opts.Logf("agentkit: connected; serving")
		err = a.Serve(wire.NewConn(rw))
		closeIfCloser(rw)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && !errors.Is(err, io.EOF) {
			opts.Logf("agentkit: session ended: %v (reconnecting)", err)
		}
		if !sleep(ctx, backoff) {
			return ctx.Err()
		}
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		next = max
	}
	return next
}

// sleep waits for d or ctx cancellation; it returns false if ctx ended.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func closeIfCloser(rw io.ReadWriter) {
	if c, ok := rw.(io.Closer); ok {
		_ = c.Close()
	}
}
