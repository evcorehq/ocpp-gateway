//go:build !unit && !functional

package relay_test

import (
	"context"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcorehq/ocppapi/gateway"
	"github.com/evcorehq/ocppgateway/relay"
	"github.com/evcorehq/ocppqueue"
	"github.com/evcorehq/ocppqueue/driver"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/proto"
)

const (
	redisImage = "redis:8"
	redisPort  = "6379/tcp"
	// redisStart bounds the start of the server, with the download of its
	// image.
	redisStart = 2 * time.Minute
	redisWait  = 10 * time.Second
	// redisRequire is the variable that makes a missing Docker a failure, as
	// in the other repositories of the engine.
	redisRequire = "TESTDB_REQUIRE_DOCKER"

	redisNode        = "gateway-1"
	redisPath        = "/ocpp/CP001"
	redisSubprotocol = "ocpp1.6"

	// The examples of OCPP-J 1.6 sections 4.2.1 and 4.2.2, and a Heartbeat CALL
	// in the same form.
	redisBoot = `[2,"19223201","BootNotification",` +
		`{"chargePointVendor":"VendorX",` +
		`"chargePointModel":"SingleSocketCharger"}]`
	redisBootResult = `[3,"19223201",{"status":"Accepted",` +
		`"currentTime":"2013-02-01T20:53:32.486Z","heartbeatInterval":300}]`
	redisHeartbeat = `[2,"19223202","Heartbeat",{}]`
)

// redisServer starts a Redis server and returns its address.
func redisServer(t *testing.T) string {
	t.Helper()

	if os.Getenv(redisRequire) == "" {
		if runtime.GOOS == "windows" {
			t.Skip("the image of the server needs Linux containers")
		}

		testcontainers.SkipIfProviderIsNotHealthy(t)
	}

	ctx, cancel := context.WithTimeout(t.Context(), redisStart)
	defer cancel()

	server, err := testcontainers.Run(
		ctx, redisImage,
		testcontainers.WithExposedPorts(redisPort),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections"),
			wait.ForListeningPort(redisPort),
		),
	)
	testcontainers.CleanupContainer(t, server)

	if err != nil {
		t.Fatal(err)
	}

	address, err := server.Endpoint(ctx, "redis")
	if err != nil {
		t.Fatal(err)
	}

	return address
}

// redisQueue opens a queue on the server at address.
//
//nolint:ireturn // The driver hands out the port.
func redisQueue(t *testing.T, address string) ocppqueue.Queue {
	t.Helper()

	queue, err := driver.Open(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = queue.Close() })

	return queue
}

// redisRelay starts a relay on the server at address and returns the URL of its
// stations.
func redisRelay(t *testing.T, address string) string {
	t.Helper()

	//nolint:exhaustruct_v5 // The defaults of the relay.
	stations := relay.New(redisQueue(t, address), redisNode, relay.Options{})
	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan error)

	go func() { ran <- stations.Run(ctx) }()

	select {
	case <-stations.Ready():
	case <-time.After(redisWait):
		t.Fatal("relay not ready")
	}

	server := httptest.NewServer(stations)

	t.Cleanup(func() {
		server.Close()
		cancel()

		err := <-ran
		if err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
	})

	return "ws" + strings.TrimPrefix(server.URL, "http")
}

// redisTake takes the next message about a station as the core, past the
// heartbeats.
//
//nolint:ireturn // The port hands out an ocppqueue.Delivery.
func redisTake(
	t *testing.T, core ocppqueue.Queue,
) (ocppqueue.Delivery, *gateway.GatewayMessage) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), redisWait)
	defer cancel()

	for {
		delivery, err := core.Receive(ctx, gateway.CoreDestination)
		if err != nil {
			t.Fatalf("no message from the gateway: %v", err)
		}

		var input gateway.CoreInput

		err = proto.Unmarshal(delivery.Message().Body, &input)
		if err != nil {
			t.Fatal(err)
		}

		if msg := input.GetGatewayMessage(); msg != nil {
			return delivery, msg
		}

		redisAck(t, delivery)
	}
}

func redisAck(t *testing.T, delivery ocppqueue.Delivery) {
	t.Helper()

	err := delivery.Ack(t.Context())
	if err != nil {
		t.Fatal(err)
	}
}

// redisAnswer sends msg as the core to the connection of from.
func redisAnswer(
	t *testing.T, core ocppqueue.Queue,
	from *gateway.GatewayMessage, msg *gateway.CoreMessage,
) {
	t.Helper()

	msg.OperatorSlug = from.GetOperatorSlug()
	msg.StationId = from.GetStationId()
	msg.ConnectionId = from.GetConnectionId()
	msg.GatewayId = from.GetGatewayId()

	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}

	err = core.Publish(
		t.Context(),
		gateway.NodeDestination(from.GetGatewayId(), from.GetBootId()),
		ocppqueue.Message{
			Key: gateway.StationKey(
				from.GetOperatorSlug(), from.GetStationId(),
			),
			Body: body,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
}

// redisAccept takes the Connect of a station and accepts it.
func redisAccept(t *testing.T, core ocppqueue.Queue) *gateway.GatewayMessage {
	t.Helper()

	delivery, connect := redisTake(t, core)

	//nolint:exhaustruct_v5 // redisAnswer fills the envelope.
	redisAnswer(t, core, connect, &gateway.CoreMessage{
		Body: &gateway.CoreMessage_ConnectResult{
			ConnectResult: &gateway.ConnectResult{
				Result: &gateway.ConnectResult_Accepted{
					Accepted: &gateway.Accepted{Subprotocol: redisSubprotocol},
				},
			},
		},
	})
	redisAck(t, delivery)

	return connect
}

// redisDial connects a station. It reports on the channel once the core has
// accepted it.
func redisDial(t *testing.T, url string) <-chan *websocket.Conn {
	t.Helper()

	dialed := make(chan *websocket.Conn)

	go func() {
		defer close(dialed)

		//nolint:exhaustruct_v5 // The defaults of the library.
		options := &websocket.DialOptions{
			Subprotocols: []string{redisSubprotocol},
		}

		//nolint:bodyclose // websocket.Dial owns the body.
		conn, _, err := websocket.Dial(t.Context(), url+redisPath, options)
		if err != nil {
			t.Errorf("dial: %v", err)

			return
		}

		dialed <- conn
	}()

	return dialed
}

// redisWantFrame takes the next message and checks that it is a Frame of the
// connection of connect with text.
func redisWantFrame(
	t *testing.T, core ocppqueue.Queue,
	connect *gateway.GatewayMessage, text string,
) {
	t.Helper()

	delivery, msg := redisTake(t, core)
	redisAck(t, delivery)

	if got := string(msg.GetFrame().GetData()); got != text ||
		msg.GetConnectionId() != connect.GetConnectionId() {
		t.Errorf("message = %v, want Frame %q", msg, text)
	}
}

// The station keeps its socket while the core restarts (ADR 0030 section 3), on
// a Redis server. The core takes the BootNotification CALL and stops before the
// Ack. The next frame waits behind it. A new core takes both in order, and its
// CALLRESULT reaches the station on the same socket.
//
// The conformance rig (evcorehq/ocpp-conformance) runs the same case with the
// real core.
func TestRedis_coreRestartKeepsSocket(t *testing.T) {
	t.Parallel()

	address := redisServer(t)
	core := redisQueue(t, address)
	dialed := redisDial(t, redisRelay(t, address))
	connect := redisAccept(t, core)
	conn := <-dialed

	for _, text := range []string{redisBoot, redisHeartbeat} {
		err := conn.Write(t.Context(), websocket.MessageText, []byte(text))
		if err != nil {
			t.Fatal(err)
		}
	}

	redisTake(t, core)

	err := core.Close()
	if err != nil {
		t.Fatal(err)
	}

	core = redisQueue(t, address)
	redisWantFrame(t, core, connect, redisBoot)
	redisWantFrame(t, core, connect, redisHeartbeat)

	//nolint:exhaustruct_v5 // redisAnswer fills the envelope.
	redisAnswer(t, core, connect, &gateway.CoreMessage{
		Body: &gateway.CoreMessage_Send{
			Send: &gateway.Send{Data: []byte(redisBootResult)},
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), redisWait)
	defer cancel()

	_, got, err := conn.Read(ctx)
	if err != nil || string(got) != redisBootResult {
		t.Errorf("station read %q, %v, want %q", got, err, redisBootResult)
	}

	_ = conn.CloseNow()
}
