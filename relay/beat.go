package relay

import (
	"context"
	"fmt"
	"time"

	"github.com/evcorehq/ocppapi/gateway"
	"go.opentelemetry.io/otel/trace"
)

// beat sends the node heartbeat until ctx ends: at once, then every
// limits.beatEvery (ADR 0030 section 5). The first good beat closes
// Ready. When no beat has succeeded for limits.beatLimit (20 seconds), the
// relay closes every socket with 1011, before the core closes the node's
// links at 30 seconds, and the stations connect again.
func (r *Relay) beat(ctx context.Context) {
	last := time.Now()

	for {
		err := r.beatOnce(ctx, last)
		if err == nil {
			last = time.Now()
		}

		if ctx.Err() != nil || !sleep(ctx, r.nextBeat(err)) {
			return
		}
	}
}

// beatOnce sends one beat. last is the time of the last good beat.
func (r *Relay) beatOnce(ctx context.Context, last time.Time) error {
	ctx, span := r.instruments.tracer.Start(ctx, spanBeat,
		trace.WithNewRoot(),
		trace.WithAttributes(gatewayKey.String(r.gatewayID)),
	)
	defer span.End()

	sendCtx, cancel := context.WithTimeout(ctx, beatTimeout)
	defer cancel()

	err := r.publishInput(sendCtx, gateway.NodeKey(r.gatewayID),
		&gateway.CoreInput{Body: &gateway.CoreInput_NodeHeartbeat{
			NodeHeartbeat: &gateway.NodeHeartbeat{
				GatewayId: r.gatewayID, BootId: r.boot,
			},
		}},
	)

	switch {
	case ctx.Err() != nil:
	case err == nil:
		r.readyOnce.Do(func() { close(r.ready) })
	default:
		fail(span, "beat failed")
		r.report(ctx, fmt.Errorf("relay: beat: %w", err))

		if time.Since(last) >= r.limits.beatLimit {
			closeAll(r.open(), codeInternalError, reasonCoreAway)
		}
	}

	return err
}

// nextBeat is the pause before the next beat: short after a failure, so
// the node is back soon, else limits.beatEvery.
func (r *Relay) nextBeat(err error) time.Duration {
	if err != nil {
		return r.limits.retry
	}

	return r.limits.beatEvery
}
