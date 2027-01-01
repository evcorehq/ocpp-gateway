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
	"unicode/utf8"

	"github.com/evcorehq/ocppgateway/internal/hostname"
	"github.com/evcorehq/ocppsecurity"
)

// Environment variable names of the gateway settings.
const (
	EnvGatewayID               = "OCPP_GATEWAY_ID"
	EnvQueueURL                = "OCPP_QUEUE_URL"
	EnvStationListenAddress    = "OCPP_STATION_LISTEN_ADDRESS"
	EnvStationTLSListenAddress = "OCPP_STATION_TLS_LISTEN_ADDRESS"
	EnvTLSCertFile             = "OCPP_TLS_CERT_FILE"
	EnvTLSKeyFile              = "OCPP_TLS_KEY_FILE"
	EnvTLSCertDir              = "OCPP_TLS_CERT_DIR"
	EnvStationDomain           = "OCPP_STATION_DOMAIN"
	EnvStationCAFile           = "OCPP_STATION_CA_FILE"
	EnvStationCRLFile          = "OCPP_STATION_CRL_FILE"
	EnvLogLevel                = "OCPP_LOG_LEVEL"
	EnvTelemetryEndpoint       = "OCPP_TELEMETRY_ENDPOINT"
)

// defaultStationListenAddress is the station listener address when
// EnvStationListenAddress is empty.
const defaultStationListenAddress = ":9000"

// portSeparator comes before the port in a TCP address.
const portSeparator = ":"

// ErrInvalidSettings is wrapped by every error that [LoadSettings] returns.
var ErrInvalidSettings = errors.New("invalid settings")

// certificateFailed is the format of an error about the TLS files.
const certificateFailed = "load gateway certificate: %w"

// Settings are the gateway settings. Each one changes infrastructure, never
// protocol behaviour.
type Settings struct {
	// QueueURL is the address of the queue server that carries the messages
	// to and from the core: Redis or Valkey, with the scheme redis, rediss
	// for TLS, or unix for a Unix socket. The core must use the same server.
	QueueURL *url.URL

	// TelemetryEndpoint is the URL of the telemetry collector. Nil means no
	// telemetry.
	TelemetryEndpoint *url.URL

	// GatewayID names this gateway node on the queue. The core sends the
	// answers for a station (ConnectResult, Send, Close) to the node that
	// holds its socket. The default is the host name with the address of
	// the listener, for example "csms-1:9000", so a node that restarts in
	// place keeps its id and two gateways on one host have two ids. A new pod
	// or container gets a new host name, and so a new id, together with new
	// sockets.
	GatewayID string

	// StationListenAddress is the TCP address where stations connect. With
	// TLSCertFile they speak wss there, unless StationTLSListenAddress is
	// set.
	StationListenAddress string

	// StationTLSListenAddress is a second TCP address, for wss only. The
	// stations at StationListenAddress then speak plain ws, so stations with
	// security profile 1 stay next to those with profile 2 or 3. Empty means
	// that there is only one address. It needs TLSCertFile and TLSKeyFile.
	StationTLSListenAddress string

	// TLSCertFile and TLSKeyFile name the PEM certificate chain and private
	// key of the gateway. Both set turns on wss, for security profiles 2
	// and 3. Both empty means plain ws. Each file can hold more than one:
	// an RSA and an ECDSA certificate serve every station (OCPP 1.6
	// Security Whitepaper, A00.FR.317).
	TLSCertFile string
	TLSKeyFile  string

	// TLSCertDir names a folder with the certificate chain and the private
	// key of each further host name, as <host name>.crt and <host name>.key.
	// The gateway picks the certificate by the host name that the station
	// asks for in the TLS handshake (RFC 6066 section 3), and uses
	// TLSCertFile for every other name. It needs TLSCertFile and TLSKeyFile.
	TLSCertDir string

	// StationDomain is the domain whose subdomains are the operators, in
	// lower case: with "example.com", the stations of the operator with the
	// slug "energia-sur" connect to energia-sur.example.com. Empty means that
	// every station belongs to the default operator (ADR 0040 of
	// evcorehq/ocpp).
	StationDomain string

	// StationCAFile names a PEM bundle of trusted CA certificates for
	// station client certificates (security profile 3). It may hold more
	// than one CA. It needs TLSCertFile, TLSKeyFile and StationCRLFile.
	StationCAFile string

	// StationCRLFile names a PEM file with the certificate revocation lists
	// of these CAs, and of each intermediate CA. The gateway refuses a station
	// certificate that its CA revoked, or for which the file has no current
	// list (OCPP 2.0.1 and 2.1, A00.FR.705). It needs StationCAFile.
	StationCRLFile string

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

	queue := load.url(EnvQueueURL, "redis", "rediss", "unix")
	if load.value(EnvQueueURL) == "" {
		load.failf(EnvQueueURL, "is required")
	}

	collector := load.url(EnvTelemetryEndpoint, "http", "https")
	level := load.logLevel()

	settings := load.stations()
	settings.QueueURL = queue
	settings.TelemetryEndpoint = collector
	settings.LogLevel = level

	return settings, errors.Join(load.errs...)
}

// LoadStationSettings is [LoadSettings] for a program that runs the gateway
// next to the core, on a queue in memory. It reads no setting of the queue
// server, the log or the telemetry, and leaves their fields empty.
func LoadStationSettings(getenv func(string) string) (Settings, error) {
	load := &loader{getenv: getenv, hostname: os.Hostname, errs: nil}
	settings := load.stations()

	return settings, errors.Join(load.errs...)
}

// stations reads the settings of the node and its station listeners.
func (l *loader) stations() Settings {
	settings := Settings{
		QueueURL:                nil,
		TelemetryEndpoint:       nil,
		GatewayID:               "",
		StationListenAddress:    l.value(EnvStationListenAddress),
		StationTLSListenAddress: l.value(EnvStationTLSListenAddress),
		TLSCertFile:             l.value(EnvTLSCertFile),
		TLSKeyFile:              l.value(EnvTLSKeyFile),
		TLSCertDir:              l.value(EnvTLSCertDir),
		StationDomain:           l.stationDomain(),
		StationCAFile:           l.value(EnvStationCAFile),
		StationCRLFile:          l.value(EnvStationCRLFile),
		LogLevel:                slog.LevelInfo,
	}

	if settings.StationListenAddress == "" {
		settings.StationListenAddress = defaultStationListenAddress
	}

	settings.GatewayID = l.gatewayID(settings.StationListenAddress)

	l.checkTLS(settings)

	return settings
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

// gatewayID returns the gateway id setting. When it is empty, the id is the
// host name with listen, the address of the listener: two gateways on one host
// must not share an id. The queue carries the id as Protocol Buffers text, so
// it is UTF-8.
func (l *loader) gatewayID(listen string) string {
	gatewayID := l.value(EnvGatewayID)
	if !utf8.ValidString(gatewayID) {
		l.failf(EnvGatewayID, "%q is not valid UTF-8", gatewayID)

		return ""
	}

	if gatewayID != "" {
		return gatewayID
	}

	host, err := l.hostname()
	if err != nil || host == "" {
		l.failf(EnvGatewayID, "is empty and the host name is unknown")

		return ""
	}

	if strings.HasPrefix(listen, portSeparator) {
		return host + listen
	}

	return host + "/" + listen
}

// stationDomain returns the station domain setting in lower case.
func (l *loader) stationDomain() string {
	domain := strings.ToLower(l.value(EnvStationDomain))
	if domain != "" && !hostname.Valid(domain) {
		l.failf(EnvStationDomain, "%q is not a domain name", domain)
	}

	return domain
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

	if (settings.StationCAFile == "") != (settings.StationCRLFile == "") {
		l.failf(EnvStationCAFile, "must be set together with %s",
			EnvStationCRLFile)
	}

	if settings.TLSCertFile != "" {
		return
	}

	const needs = "needs %s and %s"

	if settings.StationCAFile != "" {
		l.failf(EnvStationCAFile, needs, EnvTLSCertFile, EnvTLSKeyFile)
	}

	if settings.StationTLSListenAddress != "" {
		l.failf(EnvStationTLSListenAddress, needs, EnvTLSCertFile,
			EnvTLSKeyFile)
	}

	if settings.TLSCertDir != "" {
		l.failf(EnvTLSCertDir, needs, EnvTLSCertFile, EnvTLSKeyFile)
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
// (A00.FR.501 to A00.FR.503). StationCRLFile holds the revocation lists of the
// CAs. The configuration reads it again when it changed.
//
// With TLSCertDir, the configuration reads a new or changed certificate at the
// next handshake for its host name. It logs a certificate that it cannot use
// on logger, and uses the last good one, or the one of TLSCertFile. A nil
// logger logs nothing.
func (s Settings) TLSConfig(logger *slog.Logger) (*tls.Config, error) {
	if !s.TLSEnabled() {
		return nil, nil //nolint:nilnil // No config and no error: TLS is off.
	}

	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	config, err := serverConfig(s.TLSCertFile, s.TLSKeyFile)
	if err != nil {
		return nil, err
	}

	return s.addFiles(config, logger)
}

// addFiles adds the station CAs and the certificates of the further host names
// to config.
func (s Settings) addFiles(
	config *tls.Config, logger *slog.Logger,
) (*tls.Config, error) {
	if s.StationCAFile != "" {
		err := s.addStationCAs(config, logger)
		if err != nil {
			return nil, err
		}
	}

	if s.TLSCertDir != "" {
		hosts, err := newCertificateDir(s.TLSCertDir, config.Clone(), logger)
		if err != nil {
			return nil, err
		}

		config.GetConfigForClient = hosts.configFor
	}

	return config, nil
}

// addStationCAs adds the CAs of the station certificates and their revocation
// lists to config.
func (s Settings) addStationCAs(
	config *tls.Config, logger *slog.Logger,
) error {
	authorities, err := stationAuthorities(s.StationCAFile)
	if err != nil {
		return err
	}

	revocations, err := newRevocationFile(s.StationCRLFile, logger)
	if err != nil {
		return err
	}

	config.ClientCAs = authorities
	config.ClientAuth = tls.VerifyClientCertIfGiven
	config.VerifyConnection = revocations.check

	return nil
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
