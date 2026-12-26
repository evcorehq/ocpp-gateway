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

	ocppgateway "github.com/evcorehq/ocpp-gateway"
)

const (
	testDir         = "testdata"
	testDatabaseURL = "postgres://localhost:5432/ocpp"
	testCertFile    = "testdata/cert.pem"
	testKeyFile     = "testdata/key.pem"
)

// keyPairs is how many certificates testCertFile holds.
const keyPairs = 2

// certificateFailed starts the error about the TLS files.
const certificateFailed = "load gateway certificate"

// badEscapeURL has a bad percent escape in its user information.
const badEscapeURL = "postgres://u:%zzsecret@localhost" //nolint:gosec // Fake.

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

// tlsSettings returns settings with only the TLS files set.
func tlsSettings(certFile, keyFile, caFile string) ocppgateway.Settings {
	return ocppgateway.Settings{
		DatabaseURL:          nil,
		QueueURL:             nil,
		TelemetryEndpoint:    nil,
		GatewayID:            "",
		StationListenAddress: "",
		TLSCertFile:          certFile,
		TLSKeyFile:           keyFile,
		TLSCertDir:           "",
		StationDomain:        "",
		StationCAFile:        caFile,
		LogLevel:             slog.LevelInfo,
	}
}

func TestLoadSettings_Defaults(t *testing.T) {
	t.Parallel()

	got, err := ocppgateway.LoadSettings(env(map[string]string{
		ocppgateway.EnvDatabaseURL: testDatabaseURL,
	}))
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}

	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}

	want := tlsSettings("", "", "")
	want.DatabaseURL = mustParse(t, testDatabaseURL)
	want.GatewayID = host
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
		ocppgateway.EnvDatabaseURL:          " postgresql://localhost/ocpp ",
		ocppgateway.EnvQueueURL:             "nats://localhost:4222",
		ocppgateway.EnvTelemetryEndpoint:    "https://otel.example.com:4318",
		ocppgateway.EnvGatewayID:            " gateway-1 ",
		ocppgateway.EnvStationListenAddress: ":9443",
		ocppgateway.EnvTLSCertFile:          testCertFile,
		ocppgateway.EnvTLSKeyFile:           testKeyFile,
		ocppgateway.EnvTLSCertDir:           testDir,
		ocppgateway.EnvStationDomain:        "Example.com",
		ocppgateway.EnvStationCAFile:        testCertFile,
		ocppgateway.EnvLogLevel:             "DEBUG",
	}))
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}

	want := ocppgateway.Settings{
		DatabaseURL:          mustParse(t, "postgresql://localhost/ocpp"),
		QueueURL:             mustParse(t, "nats://localhost:4222"),
		TelemetryEndpoint:    mustParse(t, "https://otel.example.com:4318"),
		GatewayID:            "gateway-1",
		StationListenAddress: ":9443",
		TLSCertFile:          testCertFile,
		TLSKeyFile:           testKeyFile,
		TLSCertDir:           testDir,
		StationDomain:        "example.com",
		StationCAFile:        testCertFile,
		LogLevel:             slog.LevelDebug,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("LoadSettings = %+v, want %+v", got, want)
	}

	if !got.TLSEnabled() {
		t.Error("TLSEnabled = false, want true")
	}
}

func TestLoadSettings_InvalidURL(t *testing.T) {
	t.Parallel()

	checkInvalid(t, []invalidCase{
		{
			name:   "database URL missing",
			values: map[string]string{},
			want:   []string{"OCPP_DATABASE_URL: is required"},
		},
		{
			name: "database URL scheme",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: "mysql://localhost/ocpp",
			},
			want: []string{
				`OCPP_DATABASE_URL: scheme "mysql" is not one of postgres, ` +
					`postgresql`,
			},
		},
		{
			name: "URL that does not parse hides its text",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: badEscapeURL,
			},
			want: []string{"OCPP_DATABASE_URL: is not a URL"},
		},
		{
			name: "queue URL scheme",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvQueueURL:    "redis://localhost",
			},
			want: []string{
				`OCPP_QUEUE_URL: scheme "redis" is not one of nats, kafka`,
			},
		},
		{
			name: "telemetry endpoint scheme",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL:       testDatabaseURL,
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
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvTLSCertFile: testCertFile,
			},
			want: []string{tlsPair},
		},
		{
			name: "key without certificate",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvTLSKeyFile:  testKeyFile,
			},
			want: []string{tlsPair},
		},
		{
			name: "station CA without TLS",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL:   testDatabaseURL,
				ocppgateway.EnvStationCAFile: testCertFile,
			},
			want: []string{
				"OCPP_STATION_CA_FILE: needs OCPP_TLS_CERT_FILE and " +
					"OCPP_TLS_KEY_FILE",
			},
		},
		{
			name: "log level",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvLogLevel:    "verbose",
			},
			want: []string{
				`OCPP_LOG_LEVEL: "verbose" is not debug, info, warn or error`,
			},
		},
		{
			name: "every problem at once",
			values: map[string]string{
				ocppgateway.EnvQueueURL: "redis://localhost",
				ocppgateway.EnvLogLevel: "verbose",
			},
			want: []string{
				ocppgateway.EnvDatabaseURL,
				ocppgateway.EnvQueueURL,
				ocppgateway.EnvLogLevel,
			},
		},
	})
}

func TestLoadSettings_InvalidOperators(t *testing.T) {
	t.Parallel()

	checkInvalid(t, []invalidCase{
		{
			name: "certificate folder without TLS",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL: testDatabaseURL,
				ocppgateway.EnvTLSCertDir:  testDir,
			},
			want: []string{
				"OCPP_TLS_CERT_DIR: needs OCPP_TLS_CERT_FILE and " +
					"OCPP_TLS_KEY_FILE",
			},
		},
		{
			name: "station domain",
			values: map[string]string{
				ocppgateway.EnvDatabaseURL:   testDatabaseURL,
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
