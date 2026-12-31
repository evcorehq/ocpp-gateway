package ocppgateway

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/evcorehq/ocppgateway/internal/hostname"
	"github.com/evcorehq/ocppsecurity"
)

// The endings of the files in Settings.TLSCertDir.
const (
	certExtension = ".crt"
	keyExtension  = ".key"
)

// fileState tells whether a file changed since the gateway read it.
type fileState struct {
	modified time.Time
	size     int64
}

// hostFiles is the state of the certificate and key file of one host name.
type hostFiles struct {
	certificate fileState
	key         fileState
}

// none tells whether the host has no file.
func (f hostFiles) none() bool {
	var missing hostFiles

	return f == missing
}

// hostCertificate is what the gateway last read for one host name. config
// is nil when no version of the files was usable yet.
type hostCertificate struct {
	config *tls.Config
	files  hostFiles
}

// certificateDir gives each station the certificate of the host name that it
// connects to. A station refuses a certificate whose commonName is not that
// name (OCPP 1.6 Security Whitepaper, A00.FR.308 and A00.FR.412).
//
// It looks at the files at each handshake, so a new or renewed certificate
// needs no restart.
type certificateDir struct {
	base   *tls.Config
	logger *slog.Logger
	hosts  map[string]*hostCertificate
	path   string
	mu     sync.Mutex
}

// newCertificateDir returns the certificates of the folder path. base is the
// configuration for every other host name.
func newCertificateDir(
	path string, base *tls.Config, logger *slog.Logger,
) (*certificateDir, error) {
	_, err := os.ReadDir(path)
	if err != nil {
		return nil, fmt.Errorf("read certificate folder: %w", err)
	}

	return &certificateDir{
		base:   base,
		logger: logger,
		hosts:  make(map[string]*hostCertificate),
		path:   path,
		mu:     sync.Mutex{},
	}, nil
}

// configFor is the GetConfigForClient of the station listener. It returns nil,
// which means the base configuration, when the folder has no usable
// certificate for the host name of the handshake.
//
// The host name comes from the network, so it becomes part of a file name
// only when it is valid.
func (d *certificateDir) configFor(
	hello *tls.ClientHelloInfo,
) (*tls.Config, error) {
	host := strings.ToLower(hello.ServerName)
	if !hostname.Valid(host) {
		return nil, nil //nolint:nilnil // crypto/tls uses the base then.
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	files, err := d.state(host)
	if err != nil {
		d.warn(hello, host, err)

		return nil, nil //nolint:nilnil // crypto/tls uses the base then.
	}

	if files.none() {
		delete(d.hosts, host)

		return nil, nil //nolint:nilnil // crypto/tls uses the base then.
	}

	return d.current(hello, host, files), nil
}

// current returns the configuration of host, whose files have the given state.
// It reads the files only when that state changed.
func (d *certificateDir) current(
	hello *tls.ClientHelloInfo, host string, files hostFiles,
) *tls.Config {
	known := d.hosts[host]
	if known == nil {
		known = new(hostCertificate)
		d.hosts[host] = known
	}

	if known.files == files {
		return known.config
	}

	// A renewal writes two files, one after the other. Until both match, the
	// old certificate stays in use.
	known.files = files

	config, err := d.load(host)
	if err != nil {
		d.warn(hello, host, err)
	}

	// The gateway could not open a file that is there, for example because of
	// its permission. The correction does not change the state of the file, so
	// the next handshake tries again.
	if _, unread := errors.AsType[*fs.PathError](err); unread &&
		!errors.Is(err, fs.ErrNotExist) {
		var unknown hostFiles

		known.files = unknown
	}

	// Without an error the new certificate is in use. When one of the two files
	// is gone or not there yet, the host has none.
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		known.config = config
	}

	return known.config
}

// warn logs that the certificate of host is not usable. The gateway goes on:
// the stations of the other host names do not depend on it.
func (d *certificateDir) warn(
	hello *tls.ClientHelloInfo, host string, err error,
) {
	d.logger.WarnContext(hello.Context(), "cannot use the certificate",
		"host", host, "error", err)
}

// state returns the state of the files of host. A file that does not exist has
// the zero state.
func (d *certificateDir) state(host string) (hostFiles, error) {
	certificate, certErr := stateOf(d.file(host, certExtension))
	key, keyErr := stateOf(d.file(host, keyExtension))

	return hostFiles{certificate: certificate, key: key},
		errors.Join(certErr, keyErr)
}

// stateOf returns the state of the file name.
func stateOf(name string) (fileState, error) {
	var state fileState

	info, err := os.Stat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return state, nil
	}

	if err != nil {
		return state, fmt.Errorf("read the state of a file: %w", err)
	}

	return fileState{modified: info.ModTime(), size: info.Size()}, nil
}

// load reads the certificate of host. The rules for the stations stay the ones
// of the base configuration.
func (d *certificateDir) load(host string) (*tls.Config, error) {
	config, err := serverConfig(
		d.file(host, certExtension), d.file(host, keyExtension),
	)
	if err != nil {
		return nil, err
	}

	config.ClientCAs = d.base.ClientCAs
	config.ClientAuth = d.base.ClientAuth
	config.VerifyConnection = d.base.VerifyConnection

	return config, nil
}

// file returns the name of the file of host that ends in extension.
func (d *certificateDir) file(host, extension string) string {
	return filepath.Join(d.path, host+extension)
}

// serverConfig reads the certificate and key files into a configuration that
// follows the OCPP 1.6 Security Whitepaper.
func serverConfig(certFile, keyFile string) (*tls.Config, error) {
	//nolint:gosec // The settings name the file.
	certificates, certErr := os.ReadFile(certFile)
	//nolint:gosec // The settings name the file.
	keys, keyErr := os.ReadFile(keyFile)

	err := errors.Join(certErr, keyErr)
	if err != nil {
		return nil, fmt.Errorf(certificateFailed, err)
	}

	config, err := ocppsecurity.ServerConfig(certificates, keys)
	if err != nil {
		return nil, fmt.Errorf(certificateFailed, err)
	}

	return config, nil
}
