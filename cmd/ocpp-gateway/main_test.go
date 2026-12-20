package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ocppgateway "github.com/evcorehq/ocpp-gateway"
)

const (
	testDatabaseURL = "postgres://localhost:5432/ocpp"
	testCertFile    = "../../testdata/cert.pem"
	testKeyFile     = "../../testdata/key.pem"
	loopback        = "127.0.0.1:0"
	startTimeout    = 5 * time.Second
)

// program is one run of the gateway in a goroutine.
type program struct {
	addr net.Addr
	stop context.CancelFunc
	exit <-chan int
	logs string
}

func env(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

// logFile creates the file that a run writes its logs to. An *os.File may
// be written from the gateway goroutine while the test waits.
func logFile(t *testing.T) *os.File {
	t.Helper()

	file, err := os.Create(filepath.Join(t.TempDir(), "gateway.log"))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = file.Close() })

	return file
}

func readLogs(t *testing.T, path string) string {
	t.Helper()

	data, err := os.ReadFile(path) //nolint:gosec // A file of t.TempDir.
	if err != nil {
		t.Fatal(err)
	}

	return string(data)
}

// start runs the gateway in a goroutine and waits until it listens.
func start(t *testing.T, values map[string]string) program {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	ready := make(chan net.Addr)
	exit := make(chan int)
	logs := logFile(t)

	go func() { exit <- run(ctx, env(values), logs, ready) }()

	select {
	case addr := <-ready:
		return program{addr: addr, stop: cancel, exit: exit, logs: logs.Name()}
	case code := <-exit:
		cancel()
		t.Fatalf("gateway exited with %d before it listened: %s",
			code, readLogs(t, logs.Name()))
	case <-time.After(startTimeout):
		cancel()
		t.Fatal("gateway did not listen in time")
	}

	return program{addr: nil, stop: cancel, exit: exit, logs: logs.Name()}
}

// stopAndCheck stops the gateway and checks that it exits cleanly.
func (g program) stopAndCheck(t *testing.T) {
	t.Helper()

	g.stop()

	code := <-g.exit
	logs := readLogs(t, g.logs)

	if code != exitOK {
		t.Errorf("exit code = %d, want %d; logs: %s", code, exitOK, logs)
	}

	if !strings.Contains(logs, `"msg":"gateway stopped"`) {
		t.Errorf("logs do not say the gateway stopped: %s", logs)
	}
}

// getStatus sends GET to url with client and returns the status code.
func getStatus(t *testing.T, client *http.Client, url string) int {
	t.Helper()

	request, err := http.NewRequestWithContext(
		t.Context(), http.MethodGet, url, http.NoBody,
	)
	if err != nil {
		t.Fatal(err)
	}

	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}

	_ = response.Body.Close()

	return response.StatusCode
}

func TestRun_PlainListener(t *testing.T) {
	t.Parallel()

	gateway := start(t, map[string]string{
		ocppgateway.EnvDatabaseURL:          testDatabaseURL,
		ocppgateway.EnvStationListenAddress: loopback,
	})

	url := "http://" + gateway.addr.String() + "/ocpp/CP001"

	status := getStatus(t, http.DefaultClient, url)
	if status != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want %d",
			status, http.StatusServiceUnavailable)
	}

	gateway.stopAndCheck(t)
}

func TestRun_TLSListener(t *testing.T) {
	t.Parallel()

	gateway := start(t, map[string]string{
		ocppgateway.EnvDatabaseURL:          testDatabaseURL,
		ocppgateway.EnvStationListenAddress: loopback,
		ocppgateway.EnvTLSCertFile:          testCertFile,
		ocppgateway.EnvTLSKeyFile:           testKeyFile,
		ocppgateway.EnvStationCAFile:        testCertFile,
	})

	url := "https://" + gateway.addr.String() + "/ocpp/CP001"

	status := getStatus(t, tlsClient(t), url)
	if status != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want %d",
			status, http.StatusServiceUnavailable)
	}

	gateway.stopAndCheck(t)
}

// tlsClient returns an HTTP client that trusts the test certificate.
func tlsClient(t *testing.T) *http.Client {
	t.Helper()

	pemBytes, err := os.ReadFile(testCertFile)
	if err != nil {
		t.Fatal(err)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pemBytes)

	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		t.Fatal("http.DefaultTransport is not an *http.Transport")
	}

	transport = transport.Clone()
	//nolint:exhaustruct_v5 // The other fields keep the crypto/tls defaults.
	transport.TLSClientConfig = &tls.Config{
		RootCAs:    pool,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS12,
	}

	//nolint:exhaustruct_v5 // The other fields keep the net/http defaults.
	return &http.Client{Transport: transport}
}

func TestRun_Fails(t *testing.T) {
	t.Parallel()

	missing := filepath.Join(t.TempDir(), "missing.pem")

	tests := []struct {
		name   string
		values map[string]string
		code   int
		log    string
	}{
		{
			name:   "invalid settings",
			values: map[string]string{},
			code:   exitSettings,
			log:    "OCPP_DATABASE_URL: is required",
		},
		{
			name: "certificate file missing",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvTLSCertFile: missing,
				ocppgateway.EnvTLSKeyFile:  missing,
			},
			code: exitFailure,
			log:  "station TLS: load gateway certificate",
		},
		{
			name: "listen address invalid",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL:          testDatabaseURL,
				ocppgateway.EnvStationListenAddress: "127.0.0.1:-1",
			},
			code: exitFailure,
			log:  "listen for stations",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			logs := logFile(t)
			code := run(t.Context(), env(test.values), logs, nil)
			checkFailure(t, code, test.code, readLogs(t, logs.Name()), test.log)
		})
	}
}

func checkFailure(t *testing.T, code, wantCode int, logs, wantLog string) {
	t.Helper()

	if code != wantCode {
		t.Errorf("exit code = %d, want %d", code, wantCode)
	}

	if !strings.Contains(logs, wantLog) {
		t.Errorf("logs %q do not contain %q", logs, wantLog)
	}
}
