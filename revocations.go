package ocppgateway

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"sync"

	"github.com/evcorehq/ocppsecurity"
)

// noCertificates is the number of certificates of a station without one.
const noCertificates = 0

// revocationFile refuses the station certificates that their CA revoked: "The
// CSMS SHALL verify the validity of the certificate with the certificate
// authority server" (OCPP 2.0.1 and 2.1, A00.FR.705). The CA publishes its
// revocation lists, and the operator puts them in the file.
//
// It looks at the file at each handshake with a station certificate, so a new
// list needs no restart.
type revocationFile struct {
	fault  error
	logger *slog.Logger
	path   string
	text   []byte
	lists  ocppsecurity.RevocationLists
	mu     sync.Mutex
}

// newRevocationFile reads the revocation lists in the file path.
func newRevocationFile(
	path string, logger *slog.Logger,
) (*revocationFile, error) {
	var none ocppsecurity.RevocationLists

	file := &revocationFile{
		fault: nil, logger: logger, path: path, text: nil, lists: none,
		mu: sync.Mutex{},
	}

	return file, file.update()
}

// check is the VerifyConnection of the station listener. Package crypto/tls has
// verified the certification path before. A station of security profile 1 or 2
// sends no certificate.
func (f *revocationFile) check(state tls.ConnectionState) error {
	if len(state.PeerCertificates) == noCertificates {
		return nil
	}

	err := f.current().Check(state.VerifiedChains)
	if err != nil {
		return fmt.Errorf("station certificate: %w", err)
	}

	return nil
}

// current returns the lists in the file. While the file is gone or not usable,
// for example in the middle of a change, the last lists stay in use. They end
// at the time for their next update.
func (f *revocationFile) current() ocppsecurity.RevocationLists {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := f.update()
	if err != nil {
		f.logger.Warn("cannot use the station revocation lists", "error", err)
	}

	return f.lists
}

// update reads the file, and parses it when its text changed. It returns the
// fault of a text that is not usable again, without parsing it again.
func (f *revocationFile) update() error {
	const failed = "read station revocation lists: %w"

	text, err := os.ReadFile(f.path)
	if err != nil {
		return fmt.Errorf(failed, err)
	}

	if f.text != nil && bytes.Equal(text, f.text) {
		return f.fault
	}

	f.text, f.fault = text, nil

	lists, err := ocppsecurity.StationRevocations(text)
	if err != nil {
		f.fault = fmt.Errorf(failed, err)

		return f.fault
	}

	f.lists = lists

	return nil
}
