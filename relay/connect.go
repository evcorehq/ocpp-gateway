package relay

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/evcorehq/ocpp-gateway/traceparent"
	"github.com/evcorehq/ocppapi/gateway"
	ocppjws "github.com/evcorehq/ocppj-ws"
)

// publishTimeout bounds one Publish of the relay.
const publishTimeout = 10 * time.Second

// accept publishes Connect and waits for the ConnectResult of the core.
// When the queue does not take Connect, it refuses the upgrade with 503 at
// once (ADR 0030 section 3).
func (r *Relay) accept(
	ctx context.Context,
	handshake ocppjws.Handshake,
) (string, error) {
	held := heldSlot(ctx)
	if held == nil {
		return "", &ocppjws.RefusalError{
			StatusCode: http.StatusInternalServerError,
		}
	}

	slug, err := operator(handshake.Host, r.options.StationDomain)
	if err != nil {
		return "", err
	}

	conn := newConnection(
		slug, handshake.Identity, r.ids.next(time.Now()), r.gatewayID,
	)
	held.asked = conn
	r.add(conn)

	publishCtx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()

	msg := conn.envelope()
	msg.Body = &gateway.GatewayMessage_Connect{
		Connect: connectMessage(handshake),
	}

	msg.Traceparent = traceparent.FromContext(ctx)

	err = r.queue.Publish(publishCtx, encode(conn, msg))
	if err != nil {
		r.remove(conn)
		r.report(ctx, fmt.Errorf(
			"relay: publish Connect of station %q: %w", conn.name(), err,
		))

		return "", &ocppjws.RefusalError{
			StatusCode: http.StatusServiceUnavailable,
		}
	}

	return r.await(ctx, held, conn)
}

// await waits for the ConnectResult of conn and turns it into the answer of
// the upgrade.
func (r *Relay) await(
	ctx context.Context,
	held *slot,
	conn *connection,
) (string, error) {
	timer := time.NewTimer(r.options.ConnectTimeout)
	defer timer.Stop()

	var result *gateway.ConnectResult

	select {
	case result = <-conn.result:
	case <-timer.C:
	case <-r.stopped:
	case <-ctx.Done():
	}

	if result.GetRefused() != nil {
		r.remove(conn)

		return "", &ocppjws.RefusalError{
			StatusCode: int(result.GetRefused().GetHttpStatus()),
		}
	}

	// From here on the core holds a session for conn, so conn needs a
	// publisher that ends with Closed.
	r.keep()

	// The publisher outlives the request: it publishes Closed after the
	// socket is gone.
	publishCtx := context.WithoutCancel(ctx)

	go func() {
		defer r.end()

		r.publish(publishCtx, conn)
	}()

	if result.GetAccepted() == nil {
		// No answer: the core may still open a session for conn, so it
		// learns that the socket never opened.
		r.remove(conn)
		r.holdClosed(ctx, conn, codeAbnormalClosure, reasonConnectTimeout)

		return "", &ocppjws.RefusalError{
			StatusCode: http.StatusServiceUnavailable,
		}
	}

	subprotocol := result.GetAccepted().GetSubprotocol()
	if subprotocol == "" {
		conn.setCloseStatus(codeProtocolError, reasonNoSubprotocol)
	}

	conn.agree(subprotocol)

	held.conn = conn

	return subprotocol, nil
}

// connectMessage builds Connect from the facts of the HTTP request. Its
// deprecated gateway_id stays empty: the envelope carries the node (ADR
// 0030 section 1).
func connectMessage(handshake ocppjws.Handshake) *gateway.Connect {
	var certificates [][]byte

	if handshake.TLS != nil {
		for _, certificate := range handshake.TLS.PeerCertificates {
			certificates = append(certificates, certificate.Raw)
		}
	}

	//nolint:exhaustruct_v5 // The deprecated gateway_id stays empty.
	return &gateway.Connect{
		Subprotocols:       handshake.Subprotocols,
		Tls:                handshake.TLS != nil,
		ClientCertificates: certificates,
		Authorization:      handshake.Authorization,
	}
}
