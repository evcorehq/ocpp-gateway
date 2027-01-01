package relay

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppgateway/traceparent"
	"github.com/evcorehq/ocppws"
)

// publishTimeout bounds one Publish of the relay.
const publishTimeout = 10 * time.Second

// errNoAnswer refuses an upgrade that got no answer of the core.
var errNoAnswer = &ocppws.RefusalError{
	StatusCode: http.StatusServiceUnavailable,
}

// accept publishes Connect and waits for the ConnectResult of the core.
// When the queue does not take Connect, it refuses the upgrade with 503 at
// once (ADR 0030 section 3), and publishes Closed: an error does not prove that
// the queue did not store Connect.
func (r *Relay) accept(
	ctx context.Context,
	handshake ocppws.Handshake,
) (string, error) {
	held := heldSlot(ctx)
	if held == nil {
		return "", &ocppws.RefusalError{
			StatusCode: http.StatusInternalServerError,
		}
	}

	slug, err := operator(handshake.Host, r.options.StationDomain)
	if err != nil {
		return "", err
	}

	conn := newConnection(
		slug, handshake.Identity, r.ids.next(time.Now()), r.gatewayID, r.boot,
	)
	held.asked = conn
	r.add(conn)

	msg := conn.envelope()
	msg.Body = &gateway.GatewayMessage_Connect{
		Connect: connectMessage(handshake),
	}

	msg.Traceparent = traceparent.FromContext(ctx)

	err = r.publishInput(ctx, conn.key(), stationInput(msg))
	if err != nil {
		r.report(ctx, fmt.Errorf(
			"relay: publish Connect of station %q: %w", conn.name(), err,
		))

		if errors.Is(err, errEncode) {
			r.remove(conn)

			return "", errNoAnswer
		}

		return "", r.giveUp(ctx, conn, reasonConnectFailed)
	}

	conn.announced()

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

	var (
		result *gateway.ConnectResult
		reason string
	)

	select {
	case result = <-conn.result:
	case <-timer.C:
		reason = reasonConnectTimeout
	case <-r.stopped:
		reason = reasonGatewayStops
	case <-ctx.Done():
		reason = reasonStationLeft
	}

	if result.GetRefused() != nil {
		r.remove(conn)

		return "", &ocppws.RefusalError{
			StatusCode: int(result.GetRefused().GetHttpStatus()),
		}
	}

	if result.GetAccepted() == nil {
		return "", r.giveUp(ctx, conn, reason)
	}

	// From here on the core holds a session for conn.
	r.startPublisher(ctx, conn)

	subprotocol := result.GetAccepted().GetSubprotocol()
	if subprotocol == "" {
		conn.setCloseStatus(codeProtocolError, reasonNoSubprotocol)
	}

	conn.agree(subprotocol)

	held.conn = conn

	return subprotocol, nil
}

// giveUp ends conn without an answer of the core and returns the refusal with
// 503. The core may still open a session for conn, so it learns that the socket
// never opened.
func (r *Relay) giveUp(
	ctx context.Context,
	conn *connection,
	reason string,
) error {
	r.startPublisher(ctx, conn)
	r.remove(conn)
	r.holdClosed(ctx, conn, codeAbnormalClosure, reason)

	return errNoAnswer
}

// startPublisher starts the publisher of conn, which ends with Closed. It
// outlives the request: Closed goes out after the socket is gone.
func (r *Relay) startPublisher(ctx context.Context, conn *connection) {
	r.keep()

	publishCtx := context.WithoutCancel(ctx)

	go func() {
		defer r.end()

		r.publish(publishCtx, conn)
	}()
}

// connectMessage builds Connect from the facts of the HTTP request. Its
// deprecated gateway_id stays empty: the envelope carries the node (ADR
// 0030 section 1).
func connectMessage(handshake ocppws.Handshake) *gateway.Connect {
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
