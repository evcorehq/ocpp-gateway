//go:build !unit && !integration

package ocppgateway_test

import (
	"crypto/tls"
	"errors"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/evcorehq/ocppgateway"
)

const (
	testDir      = "testdata"
	testListen   = ":9001"
	testQueueURL = "redis://localhost:6379/0"
	testCertFile = "testdata/cert.pem"
	testCRLFile  = "testdata/crl.pem"
	testKeyFile  = "testdata/key.pem"
)

// keyPairs is how many certificates testCertFile holds.
const keyPairs = 2

// revocationPair is the error about only one of the station CA files.
const revocationPair = "OCPP_STATION_CA_FILE: must be set together with " +
	"OCPP_STATION_CRL_FILE"

// certificateFailed starts the error about the TLS files.
const certificateFailed = "load gateway certificate"

// badEscapeURL has a bad percent escape in its user information.
const badEscapeURL = "redis://u:%zzsecret@localhost" //nolint:gosec // Fake.

// invalidCase is one set of environment values that LoadSettings refuses.
type invalidCase struct {
	name   string
	values map[string]string
	want   []string
}

func env(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func mustParse(t *testing.T, raw string) *url.URL {
	t.Helper()

	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}

	return parsed
}

// tlsSettings returns the settings of a TLS listener. A station CA comes with
// its revocation lists.
func tlsSettings(certFile, keyFile, caFile string) ocppgateway.Settings {
	revocations := ""
	if caFile != "" {
		revocations = testCRLFile
	}

	return ocppgateway.Settings{
		QueueURL:                nil,
		TelemetryEndpoint:       nil,
		GatewayID:               "",
		StationListenAddress:    "",
		StationTLSListenAddress: "",
		TLSCertFile:             certFile,
		TLSKeyFile:              keyFile,
		TLSCertDir:              "",
		StationDomain:           "",
		StationCAFile:           caFile,
		StationCRLFile:          revocations,
		LogLevel:                slog.LevelInfo,
	}
}

func TestLoadSettings_Defaults(t *testing.T) {
	t.Parallel()

	got, err := ocppgateway.LoadSettings(env(map[string]string{
		ocppgateway.EnvQueueURL: testQueueURL,
	}))
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}

	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}

	want := tlsSettings("", "", "")
	want.QueueURL = mustParse(t, testQueueURL)
	want.GatewayID = host + ":9000"
	want.StationListenAddress = ":9000"

	if !reflect.DeepEqual(got, want) {
		t.Errorf("LoadSettings = %+v, want %+v", got, want)
	}

	if got.TLSEnabled() {
		t.Error("TLSEnabled = true, want false")
	}
}

func TestLoadSettings_AllSet(t *testing.T) {
	t.Parallel()

	got, err := ocppgateway.LoadSettings(env(map[string]string{
		ocppgateway.EnvQueueURL:                " rediss://localhost:6379 ",
		ocppgateway.EnvTelemetryEndpoint:       "https://otel.example.com:4318",
		ocppgateway.EnvGatewayID:               " gateway-1 ",
		ocppgateway.EnvStationListenAddress:    testListen,
		ocppgateway.EnvStationTLSListenAddress: " :9443 ",
		ocppgateway.EnvTLSCertFile:             testCertFile,
		ocppgateway.EnvTLSKeyFile:              testKeyFile,
		ocppgateway.EnvTLSCertDir:              testDir,
		ocppgateway.EnvStationDomain:           "Example.com",
		ocppgateway.EnvStationCAFile:           testCertFile,
		ocppgateway.EnvStationCRLFile:          testCRLFile,
		ocppgateway.EnvLogLevel:                "DEBUG",
	}))
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}

	want := ocppgateway.Settings{
		QueueURL:                mustParse(t, "rediss://localhost:6379"),
		TelemetryEndpoint:       mustParse(t, "https://otel.example.com:4318"),
		GatewayID:               "gateway-1",
		StationListenAddress:    testListen,
		StationTLSListenAddress: ":9443",
		TLSCertFile:             testCertFile,
		TLSKeyFile:              testKeyFile,
		TLSCertDir:              testDir,
		StationDomain:           "example.com",
		StationCAFile:           testCertFile,
		StationCRLFile:          testCRLFile,
		LogLevel:                slog.LevelDebug,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("LoadSettings = %+v, want %+v", got, want)
	}

	if !got.TLSEnabled() {
		t.Error("TLSEnabled = false, want true")
	}
}

// A program with the queue in its memory reads only the settings of the
// stations. A queue address that the gateway alone refuses is no problem.
func TestLoadStationSettings(t *testing.T) {
	t.Parallel()

	values := map[string]string{
		ocppgateway.EnvQueueURL:             "memory://",
		ocppgateway.EnvGatewayID:            "node",
		ocppgateway.EnvStationListenAddress: testListen,
		ocppgateway.EnvTLSCertFile:          testCertFile,
		ocppgateway.EnvTLSKeyFile:           testKeyFile,
	}

	got, err := ocppgateway.LoadStationSettings(env(values))
	if err != nil {
		t.Fatalf("LoadStationSettings: %v", err)
	}

	want := tlsSettings(testCertFile, testKeyFile, "")
	want.GatewayID = "node"
	want.StationListenAddress = testListen

	if !reflect.DeepEqual(got, want) {
		t.Errorf("LoadStationSettings = %+v, want %+v", got, want)
	}

	delete(values, ocppgateway.EnvTLSKeyFile)

	_, err = ocppgateway.LoadStationSettings(env(values))
	if !errors.Is(err, ocppgateway.ErrInvalidSettings) {
		t.Errorf("error = %v, want ErrInvalidSettings", err)
	}
}

func TestLoadSettings_InvalidURL(t *testing.T) {
	t.Parallel()

	checkInvalid(t, []invalidCase{
		{
			name:   "queue URL missing",
			values: map[string]string{},
			want:   []string{"OCPP_QUEUE_URL: is required"},
		},
		{
			name: "queue URL scheme",
			values: map[string]string{
				ocppgateway.EnvQueueURL: "postgres://localhost/ocpp",
			},
			want: []string{
				`OCPP_QUEUE_URL: scheme "postgres" is not one of redis, ` +
					`rediss, unix`,
			},
		},
		{
			name: "URL that does not parse hides its text",
			values: map[string]string{
				ocppgateway.EnvQueueURL: badEscapeURL,
			},
			want: []string{"OCPP_QUEUE_URL: is not a URL"},
		},
		{
			name: "telemetry endpoint scheme",
			values: map[string]string{
				ocppgateway.EnvQueueURL:          testQueueURL,
				ocppgateway.EnvTelemetryEndpoint: "localhost:4318",
			},
			want: []string{
				`OCPP_TELEMETRY_ENDPOINT: scheme "localhost" is not one of ` +
					`http, https`,
			},
		},
	})
}

func TestLoadSettings_InvalidOther(t *testing.T) {
	t.Parallel()

	const tlsPair = "OCPP_TLS_CERT_FILE: must be set together with " +
		"OCPP_TLS_KEY_FILE"

	checkInvalid(t, []invalidCase{
		{
			name: "certificate without key",
			values: map[string]string{
				ocppgateway.EnvQueueURL:    testQueueURL,
				ocppgateway.EnvTLSCertFile: testCertFile,
			},
			want: []string{tlsPair},
		},
		{
			name: "key without certificate",
			values: map[string]string{
				ocppgateway.EnvQueueURL:   testQueueURL,
				ocppgateway.EnvTLSKeyFile: testKeyFile,
			},
			want: []string{tlsPair},
		},
		{
			name: "log level",
			values: map[string]string{
				ocppgateway.EnvQueueURL: testQueueURL,
				ocppgateway.EnvLogLevel: "verbose",
			},
			want: []string{
				`OCPP_LOG_LEVEL: "verbose" is not debug, info, warn or error`,
			},
		},
		{
			name: "every problem at once",
			values: map[string]string{
				ocppgateway.EnvQueueURL: "postgres://localhost",
				ocppgateway.EnvLogLevel: "verbose",
			},
			want: []string{
				ocppgateway.EnvQueueURL,
				ocppgateway.EnvLogLevel,
			},
		},
	})
}

func TestLoadSettings_InvalidStationCA(t *testing.T) {
	t.Parallel()

	checkInvalid(t, []invalidCase{
		{
			name: "station CA without TLS",
			values: map[string]string{
				ocppgateway.EnvQueueURL:       testQueueURL,
				ocppgateway.EnvStationCAFile:  testCertFile,
				ocppgateway.EnvStationCRLFile: testCRLFile,
			},
			want: []string{
				"OCPP_STATION_CA_FILE: needs OCPP_TLS_CERT_FILE and " +
					"OCPP_TLS_KEY_FILE",
			},
		},
		{
			name: "station CA without revocation lists",
			values: map[string]string{
				ocppgateway.EnvQueueURL:      testQueueURL,
				ocppgateway.EnvTLSCertFile:   testCertFile,
				ocppgateway.EnvTLSKeyFile:    testKeyFile,
				ocppgateway.EnvStationCAFile: testCertFile,
			},
			want: []string{revocationPair},
		},
		{
			name: "revocation lists without station CA",
			values: map[string]string{
				ocppgateway.EnvQueueURL:       testQueueURL,
				ocppgateway.EnvStationCRLFile: testCRLFile,
			},
			want: []string{revocationPair},
		},
	})
}

func TestLoadSettings_InvalidOperators(t *testing.T) {
	t.Parallel()

	checkInvalid(t, []invalidCase{
		{
			name: "TLS address without TLS",
			values: map[string]string{
				ocppgateway.EnvQueueURL:                testQueueURL,
				ocppgateway.EnvStationTLSListenAddress: ":9443",
			},
			want: []string{
				"OCPP_STATION_TLS_LISTEN_ADDRESS: needs " +
					"OCPP_TLS_CERT_FILE and OCPP_TLS_KEY_FILE",
			},
		},
		{
			name: "certificate folder without TLS",
			values: map[string]string{
				ocppgateway.EnvQueueURL:   testQueueURL,
				ocppgateway.EnvTLSCertDir: testDir,
			},
			want: []string{
				"OCPP_TLS_CERT_DIR: needs OCPP_TLS_CERT_FILE and " +
					"OCPP_TLS_KEY_FILE",
			},
		},
		{
			name: "gateway id that is not UTF-8",
			values: map[string]string{
				ocppgateway.EnvQueueURL:  testQueueURL,
				ocppgateway.EnvGatewayID: "gateway-\xff",
			},
			want: []string{
				`OCPP_GATEWAY_ID: "gateway-\xff" is not valid UTF-8`,
			},
		},
		{
			name: "station domain",
			values: map[string]string{
				ocppgateway.EnvQueueURL:      testQueueURL,
				ocppgateway.EnvStationDomain: "*.example.com",
			},
			want: []string{
				`OCPP_STATION_DOMAIN: "*.example.com" is not a domain name`,
			},
		},
	})
}

// checkInvalid runs LoadSettings on each case and checks that the error
// wraps ErrInvalidSettings, holds every wanted text and shows no password.
func checkInvalid(t *testing.T, cases []invalidCase) {
	t.Helper()

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			_, err := ocppgateway.LoadSettings(env(test.values))
			checkInvalidError(t, err, test.want)
		})
	}
}

func checkInvalidError(t *testing.T, err error, want []string) {
	t.Helper()

	if !errors.Is(err, ocppgateway.ErrInvalidSettings) {
		t.Fatalf("error = %v, want ErrInvalidSettings", err)
	}

	for _, text := range want {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("error %q does not contain %q", err, text)
		}
	}

	if strings.Contains(err.Error(), "secret") {
		t.Errorf("error %q shows the password", err)
	}
}

func TestSettings_TLSConfig_Off(t *testing.T) {
	t.Parallel()

	config, err := tlsSettings("", "", "").
		TLSConfig(slog.Default())
	if config != nil || err != nil {
		t.Fatalf("TLSConfig = %v, %v; want nil, nil", config, err)
	}
}

// The gateway serves an RSA and an ECDSA certificate from one file (OCPP 1.6
// Security Whitepaper, A00.FR.317).
func TestSettings_TLSConfig_ServerCertificate(t *testing.T) {
	t.Parallel()

	config, err := tlsSettings(testCertFile, testKeyFile, "").
		TLSConfig(slog.Default())
	if err != nil {
		t.Fatalf("TLSConfig: %v", err)
	}

	if config.MinVersion != tls.VersionTLS12 {
		t.Errorf("MinVersion = %x, want TLS 1.2", config.MinVersion)
	}

	if len(config.Certificates) != keyPairs {
		t.Errorf("%d certificates, want the RSA and the ECDSA one",
			len(config.Certificates))
	}

	if config.ClientAuth != tls.NoClientCert || config.ClientCAs != nil {
		t.Errorf(
			"ClientAuth = %v, want no client certificate",
			config.ClientAuth,
		)
	}
}

func TestSettings_TLSConfig_StationCA(t *testing.T) {
	t.Parallel()

	settings := tlsSettings(testCertFile, testKeyFile, testCertFile)

	config, err := settings.TLSConfig(slog.Default())
	if err != nil {
		t.Fatalf("TLSConfig: %v", err)
	}

	if config.ClientAuth != tls.VerifyClientCertIfGiven {
		t.Errorf("ClientAuth = %v, want %v",
			config.ClientAuth, tls.VerifyClientCertIfGiven)
	}

	if config.ClientCAs == nil {
		t.Error("ClientCAs = nil")
	}
}

func TestSettings_TLSConfig_Errors(t *testing.T) {
	t.Parallel()

	missing := filepath.Join(t.TempDir(), "missing.pem")

	tests := []struct {
		name     string
		settings ocppgateway.Settings
		want     string
	}{
		{
			name:     "certificate file missing",
			settings: tlsSettings(missing, testKeyFile, ""),
			want:     certificateFailed,
		},
		{
			name:     "key file missing",
			settings: tlsSettings(testCertFile, missing, ""),
			want:     certificateFailed,
		},
		{
			name:     "key file without key",
			settings: tlsSettings(testCertFile, testCertFile, ""),
			want:     certificateFailed,
		},
		{
			name:     "CA file missing",
			settings: tlsSettings(testCertFile, testKeyFile, missing),
			want:     "read station CA bundle",
		},
		{
			name:     "CA file without certificate",
			settings: tlsSettings(testCertFile, testKeyFile, testKeyFile),
			want:     "invalid station CA",
		},
	}

	for _, test := range tests {
		_, err := test.settings.TLSConfig(slog.Default())
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: error = %v, want %q", test.name, err, test.want)
		}
	}
}
