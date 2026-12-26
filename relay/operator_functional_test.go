//go:build !unit && !integration

package relay_test

import (
	"net/http"
	"testing"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocpp-gateway/queue"
	"github.com/evcorehq/ocppapi/gateway"
)

// Two operators, below the domain that the tests serve.
const (
	stationDomain = "example.com"
	operatorA     = "energia-sur"
	operatorB     = "norte-2"
)

// The host name that a station connects to names its operator.
func TestOperator_FromTheHostName(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	for host, want := range map[string]string{
		"energia-sur.example.com":      operatorA,
		"energia-sur.example.com:9000": operatorA,
		"Energia-Sur.EXAMPLE.com.":     operatorA,
		"default.example.com":          queue.DefaultOperator,
		"example.com":                  queue.DefaultOperator,
		"energia-sur.example.org":      queue.DefaultOperator,
		"notexample.com":               queue.DefaultOperator,
		"192.0.2.1:9000":               queue.DefaultOperator,
		"[2001:db8::1]:9000":           queue.DefaultOperator,
	} {
		dialed := link.dialHost(host, stationPath, nil, ocpp16)
		connect := link.fromGateway(t)

		if got := connect.GetOperatorSlug(); got != want {
			t.Errorf("%s: operator = %q, want %q", host, got, want)
		}

		link.toGateway(t, accepted(connect))

		result := <-dialed
		if result.err != nil {
			t.Fatalf(dialFailed, result.err)
		}

		_ = result.conn.CloseNow()

		link.fromGateway(t)
	}
}

// A name below the domain that cannot be a slug is no endpoint URL of an
// operator. The core never hears of it.
func TestOperator_NotASlug(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	for _, host := range []string{
		"a.energia-sur.example.com",
		".example.com",
		"-energia.example.com",
		"energia_sur.example.com",
	} {
		result := <-link.dialHost(host, stationPath, nil, ocpp16)
		if result.err == nil {
			t.Fatalf("%s: the station connected", host)
		}

		if result.response.StatusCode != http.StatusNotFound {
			t.Errorf("%s: HTTP status = %d, want 404",
				host, result.response.StatusCode)
		}
	}

	// The next message on the queue is the Connect of this station.
	_, connect := link.open(t)
	if connect.GetConnect() == nil {
		t.Errorf("message = %v, want Connect", connect)
	}
}

// Two operators with the same station identity have two stations: both stay
// connected, and each one gets only its own frames.
func TestOperator_SameStationIDTwice(t *testing.T) {
	t.Parallel()

	link := newHarness(t, nil)

	stationA := link.openAt(t, operatorA)
	stationB := link.openAt(t, operatorB)

	for slug, station := range map[string]operatorStation{
		operatorA: stationA, operatorB: stationB,
	} {
		writeText(t, station.conn, slug)

		frame := link.fromGateway(t)
		wantFrame(t, frame, station.connect, slug)

		if frame.GetOperatorSlug() != slug {
			t.Errorf("operator = %q, want %q", frame.GetOperatorSlug(), slug)
		}

		link.toGateway(t, send(station.connect, slug))

		if got := readText(t, station.conn); got != slug {
			t.Errorf(readMismatch, got, slug)
		}
	}
}

// operatorStation is an open station of one operator.
type operatorStation struct {
	conn    *websocket.Conn
	connect *gateway.GatewayMessage
}

// openAt connects the station of the operator slug.
func (link *harness) openAt(t *testing.T, slug string) operatorStation {
	t.Helper()

	dialed := link.dialHost(slug+"."+stationDomain, stationPath, nil, ocpp16)
	connect := link.fromGateway(t)
	link.toGateway(t, accepted(connect))

	result := <-dialed
	if result.err != nil {
		t.Fatalf(dialFailed, result.err)
	}

	t.Cleanup(func() { _ = result.conn.CloseNow() })

	return operatorStation{conn: result.conn, connect: connect}
}
