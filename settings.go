package ocppgateway

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"

	"github.com/evcorehq/ocppsecurity"
)

// Environment variable names of the gateway settings.
const (
	EnvDatabaseURL          = "OCPP_DATABASE_URL"
	EnvGatewayID            = "OCPP_GATEWAY_ID"
	EnvQueueURL             = "OCPP_QUEUE_URL"
	EnvStationListenAddress = "OCPP_STATION_LISTEN_ADDRESS"
	EnvTLSCertFile          = "OCPP_TLS_CERT_FILE"
	EnvTLSKeyFile           = "OCPP_TLS_KEY_FILE"
	EnvStationCAFile        = "OCPP_STATION_CA_FILE"
	EnvLogLevel             = "OCPP_LOG_LEVEL"
	EnvTelemetryEndpoint    = "OCPP_TELEMETRY_ENDPOINT"
)

// defaultStationListenAddress is the station listener address when
// EnvStationListenAddress is empty.
const defaultStationListenAddress = ":9000"

// ErrInvalidSettings is wrapped by every error that [LoadSettings] returns.
var ErrInvalidSettings = errors.New("invalid settings")

// certificateFailed is the format of an error about the TLS files.
const certificateFailed = "load gateway certificate: %w"

// Settings are the gateway settings. Each one changes infrastructure, never
// protocol behaviour.
type Settings struct {
	// DatabaseURL is the PostgreSQL 19 (or later) connection URL. It also
	// carries the queue when QueueURL is nil.
	DatabaseURL *url.URL

	// QueueURL selects NATS JetStream (scheme nats) or Kafka (scheme kafka)
	// for the queue. Nil means the queue runs in PostgreSQL.
	QueueURL *url.URL

	// TelemetryEndpoint is the URL of the telemetry collector. Nil means no
	// telemetry.
	TelemetryEndpoint *url.URL

	// GatewayID names this gateway node on the queue. The core sends the
	// answers for a station (ConnectResult, Send, Close) to the node that
	// holds its socket. The default is the host name, so a node that
	// restarts in place keeps its id. A new pod or container gets a new
	// host name, and so a new id, together with new sockets.
	GatewayID string

	// StationListenAddress is the TCP address where stations connect.
	StationListenAddress string

	// TLSCertFile and TLSKeyFile name the PEM certificate chain and private
	// key of the gateway. Both set turns on wss, for security profiles 2
	// and 3. Both empty means plain ws. Each file can hold more than one:
	// an RSA and an ECDSA certificate serve every station (OCPP 1.6
	// Security Whitepaper, A00.FR.317).
	TLSCertFile string
	TLSKeyFile  string

	// StationCAFile names a PEM bundle of trusted CA certificates for
	// station client certificates (security profile 3). It may hold more
	// than one CA. It needs TLSCertFile and TLSKeyFile.
	StationCAFile string

	// LogLevel is the lowest level the gateway logs.
	LogLevel slog.Level
}

// loader collects the problems that LoadSettings finds.
type loader struct {
	getenv   func(string) string
	hostname func() (string, error)
	errs     []error
}

// LoadSettings reads the gateway settings through getenv, which is usually
// [os.Getenv]. It checks every value and returns all problems at once, each
// wrapping [ErrInvalidSettings]. It reads no file.
func LoadSettings(getenv func(string) string) (Settings, error) {
	load := &loader{getenv: getenv, hostname: os.Hostname, errs: nil}

	settings := Settings{
		DatabaseURL: load.url(
			EnvDatabaseURL,
			"postgres",
			"postgresql",
		),
		QueueURL:             load.url(EnvQueueURL, "nats", "kafka"),
		TelemetryEndpoint:    load.url(EnvTelemetryEndpoint, "http", "https"),
		GatewayID:            load.gatewayID(),
		StationListenAddress: load.value(EnvStationListenAddress),
		TLSCertFile:          load.value(EnvTLSCertFile),
		TLSKeyFile:           load.value(EnvTLSKeyFile),
		StationCAFile:        load.value(EnvStationCAFile),
		LogLevel:             load.logLevel(),
	}

	if load.value(EnvDatabaseURL) == "" {
		load.failf(EnvDatabaseURL, "is required")
	}

	if settings.StationListenAddress == "" {
		settings.StationListenAddress = defaultStationListenAddress
	}

	load.checkTLS(settings)

	return settings, errors.Join(load.errs...)
}

// value returns the trimmed value of the environment variable name.
func (l *loader) value(name string) string {
	return strings.TrimSpace(l.getenv(name))
}

// failf records one problem with the setting name.
func (l *loader) failf(name, format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf(
		"%w: %s: %s", ErrInvalidSettings, name, fmt.Sprintf(format, args...),
	))
}

// url parses the setting name as a URL with one of schemes. It returns nil
// for an empty value.
func (l *loader) url(name string, schemes ...string) *url.URL {
	raw := l.value(name)
	if raw == "" {
		return nil
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		// The error text of net/url holds the whole URL, with any password,
		// so it stays out of the message.
		l.failf(name, "is not a URL")

		return nil
	}

	for _, scheme := range schemes {
		if strings.EqualFold(parsed.Scheme, scheme) {
			return parsed
		}
	}

	l.failf(name, "scheme %q is not one of %s",
		parsed.Scheme, strings.Join(schemes, ", "))

	return nil
}

// gatewayID returns the gateway id setting, or the host name when it is
// empty.
func (l *loader) gatewayID() string {
	gatewayID := l.value(EnvGatewayID)
	if gatewayID != "" {
		return gatewayID
	}

	gatewayID, err := l.hostname()
	if err != nil || gatewayID == "" {
		l.failf(EnvGatewayID, "is empty and the host name is unknown")

		return ""
	}

	return gatewayID
}

// logLevel parses the log level setting. Empty means info.
func (l *loader) logLevel() slog.Level {
	var level slog.Level

	raw := l.value(EnvLogLevel)
	if raw == "" {
		return level
	}

	err := level.UnmarshalText([]byte(raw))
	if err != nil {
		l.failf(EnvLogLevel, "%q is not debug, info, warn or error", raw)
	}

	return level
}

// checkTLS records the problems of the TLS file settings.
func (l *loader) checkTLS(settings Settings) {
	if (settings.TLSCertFile == "") != (settings.TLSKeyFile == "") {
		l.failf(EnvTLSCertFile, "must be set together with %s", EnvTLSKeyFile)
	}

	if settings.StationCAFile != "" && settings.TLSCertFile == "" {
		l.failf(
			EnvStationCAFile,
			"needs %s and %s",
			EnvTLSCertFile,
			EnvTLSKeyFile,
		)
	}
}

// TLSEnabled reports whether the gateway serves wss.
func (s Settings) TLSEnabled() bool {
	return s.TLSCertFile != "" && s.TLSKeyFile != ""
}

// TLSConfig reads the certificate files and returns the TLS configuration
// of the station listener. It returns nil and no error when TLS is off.
//
// [ocppsecurity.ServerConfig] sets the versions, the cipher suites and the
// rules for the certificates: TLS 1.2 or above (OCPP 1.6 Security Whitepaper,
// A00.FR.312, A00.FR.416).
// With a station CA bundle, a client certificate is checked when the
// station sends one. The gateway does not demand it: the core decides, with
// the security profile of the station, whether the connection may stay. A
// bundle with a certificate that is not a CA, or with a weak key, is refused
// (A00.FR.501 to A00.FR.503).
func (s Settings) TLSConfig() (*tls.Config, error) {
	if !s.TLSEnabled() {
		return nil, nil //nolint:nilnil // No config and no error: TLS is off.
	}

	certificates, certErr := os.ReadFile(s.TLSCertFile)
	keys, keyErr := os.ReadFile(s.TLSKeyFile)

	err := errors.Join(certErr, keyErr)
	if err != nil {
		return nil, fmt.Errorf(certificateFailed, err)
	}

	config, err := ocppsecurity.ServerConfig(certificates, keys)
	if err != nil {
		return nil, fmt.Errorf(certificateFailed, err)
	}

	if s.StationCAFile == "" {
		return config, nil
	}

	pool, err := stationAuthorities(s.StationCAFile)
	if err != nil {
		return nil, err
	}

	config.ClientCAs = pool
	config.ClientAuth = tls.VerifyClientCertIfGiven

	return config, nil
}

// stationAuthorities reads the PEM bundle of the CAs that may sign the
// certificate of a station.
func stationAuthorities(path string) (*x509.CertPool, error) {
	//nolint:gosec // The operator names the file.
	certificates, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read station CA bundle: %w", err)
	}

	pool, err := ocppsecurity.StationAuthorities(certificates)
	if err != nil {
		return nil, fmt.Errorf("read station CA bundle %s: %w", path, err)
	}

	return pool, nil
}
