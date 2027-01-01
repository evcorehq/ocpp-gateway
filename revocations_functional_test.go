//go:build !unit && !integration

package ocppgateway_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	stationSerial = 7
	otherSerial   = 8
	crlType       = "X509 CRL"
	noNanoseconds = 0
	cannotUse     = "cannot use the station revocation lists"
	notRefused    = "a revoked certificate: %v, want a refusal"
	validRefused  = "a valid certificate: %v"
)

// stationCA issues station certificates and revocation lists, and holds the
// configuration of a gateway that trusts it.
type stationCA struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	config      *tls.Config
	logs        *bytes.Buffer
	caFile      string
	crlFile     string
	writes      int
}

func newStationCA(t *testing.T) *stationCA {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	folder := t.TempDir()
	authority := &stationCA{
		certificate: nil, key: key, config: nil, logs: &bytes.Buffer{},
		caFile:  filepath.Join(folder, "ca.pem"),
		crlFile: filepath.Join(folder, "crl.pem"), writes: noWrites,
	}

	//nolint:exhaustruct_v5 // The other fields do not matter here.
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(firstSerial),
		Subject:               pkix.Name{CommonName: "Station CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	authority.certificate = authority.issue(t, template, template, key)

	err = os.WriteFile(
		authority.caFile, pemOf("CERTIFICATE", authority.certificate.Raw),
		ownerOnly,
	)
	if err != nil {
		t.Fatal(err)
	}

	authority.publish(t, authority.list(t, time.Hour))

	settings := tlsSettings(testCertFile, testKeyFile, authority.caFile)
	settings.StationCRLFile = authority.crlFile

	authority.config, err = settings.TLSConfig(
		slog.New(slog.NewTextHandler(authority.logs, nil)),
	)
	if err != nil {
		t.Fatalf("TLSConfig: %v", err)
	}

	return authority
}

// issue signs template with the key of the CA.
func (a *stationCA) issue(
	t *testing.T, template, parent *x509.Certificate, owner *ecdsa.PrivateKey,
) *x509.Certificate {
	t.Helper()

	raw, err := x509.CreateCertificate(
		rand.Reader, template, parent, owner.Public(), a.key,
	)
	if err != nil {
		t.Fatal(err)
	}

	certificate, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}

	return certificate
}

// station returns a new station certificate.
func (a *stationCA) station(t *testing.T) *tls.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	//nolint:exhaustruct_v5 // The other fields do not matter here.
	template := &x509.Certificate{
		SerialNumber: big.NewInt(stationSerial),
		Subject: pkix.Name{
			Organization: []string{"evcorehq"}, CommonName: "CP001",
		},
		NotBefore:   time.Now().Add(-time.Hour),
		NotAfter:    time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	certificate := a.issue(t, template, a.certificate, key)

	//nolint:exhaustruct_v5 // The other fields do not matter here.
	return &tls.Certificate{
		Certificate: [][]byte{certificate.Raw}, PrivateKey: key,
	}
}

// list returns a revocation list that is current for the given time.
func (a *stationCA) list(
	t *testing.T, current time.Duration, revoked ...int64,
) []byte {
	t.Helper()

	entries := make([]x509.RevocationListEntry, len(revoked))
	for i, serial := range revoked {
		//nolint:exhaustruct_v5 // The other fields do not matter here.
		entries[i] = x509.RevocationListEntry{
			SerialNumber:   big.NewInt(serial),
			RevocationTime: time.Now().Add(-time.Minute),
		}
	}

	//nolint:exhaustruct_v5 // The other fields do not matter here.
	raw, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:                    big.NewInt(firstSerial),
		ThisUpdate:                time.Now().Add(-time.Hour),
		NextUpdate:                time.Now().Add(current),
		RevokedCertificateEntries: entries,
	}, a.certificate, a.key)
	if err != nil {
		t.Fatal(err)
	}

	return pemOf(crlType, raw)
}

// publish stores the revocation file with a modification time of its own.
func (a *stationCA) publish(t *testing.T, data []byte) {
	t.Helper()

	err := os.WriteFile(a.crlFile, data, ownerOnly)
	if err != nil {
		t.Fatal(err)
	}

	a.writes++
	moment := time.Unix(int64(a.writes), noNanoseconds)

	err = os.Chtimes(a.crlFile, moment, moment)
	if err != nil {
		t.Fatal(err)
	}
}

// connect returns the result of a handshake at the gateway. A nil certificate
// is a station of security profile 2.
func (a *stationCA) connect(
	t *testing.T, certificate *tls.Certificate,
) error {
	t.Helper()

	gatewaySide, stationSide := net.Pipe()

	defer func() {
		_ = gatewaySide.Close()
		_ = stationSide.Close()
	}()

	//nolint:exhaustruct_v5,gosec // Only the check at the gateway matters.
	config := &tls.Config{
		InsecureSkipVerify: true, ServerName: baseHost,
	}
	if certificate != nil {
		config.Certificates = []tls.Certificate{*certificate}
	}

	station := tls.Client(stationSide, config)

	go func() {
		// The result of the gateway is what matters. Reading on takes its
		// alert from the pipe.
		if station.HandshakeContext(t.Context()) == nil {
			_, _ = station.Read(make([]byte, oneWarning))
		}
	}()

	//nolint:wrapcheck // The test reads the error itself.
	return tls.Server(gatewaySide, a.config).HandshakeContext(t.Context())
}

// refused reports whether the gateway refused the station certificate.
func refused(err error) bool {
	return err != nil &&
		strings.Contains(err.Error(), "wrong or missing station certificate")
}

// "The CSMS SHALL verify the validity of the certificate with the certificate
// authority server" (OCPP 2.0.1 and 2.1, A00.FR.705).
func TestRevocations_RefuseARevokedCertificate(t *testing.T) {
	t.Parallel()

	authority := newStationCA(t)
	station := authority.station(t)

	err := authority.connect(t, station)
	if err != nil {
		t.Fatalf(validRefused, err)
	}

	authority.publish(t, authority.list(t, time.Hour, stationSerial))

	err = authority.connect(t, station)
	if !refused(err) {
		t.Errorf(notRefused, err)
	}

	authority.publish(t, authority.list(t, time.Hour, otherSerial))

	err = authority.connect(t, station)
	if err != nil {
		t.Errorf("another certificate is revoked: %v", err)
	}
}

// Stations that connect at the same moment read one new file.
func TestRevocations_ManyStations(t *testing.T) {
	t.Parallel()

	const stations = 20

	authority := newStationCA(t)
	station := authority.station(t)
	authority.publish(t, authority.list(t, time.Hour, stationSerial))

	start := make(chan struct{})

	var group sync.WaitGroup

	for range stations {
		group.Go(func() {
			<-start

			err := authority.connect(t, station)
			if !refused(err) {
				t.Errorf(notRefused, err)
			}
		})
	}

	close(start)
	group.Wait()
}

// Without a current list, the gateway cannot verify the certificate.
func TestRevocations_RefuseWithAnOldList(t *testing.T) {
	t.Parallel()

	authority := newStationCA(t)
	authority.publish(t, authority.list(t, -time.Minute))

	err := authority.connect(t, authority.station(t))
	if !refused(err) {
		t.Errorf("an old list: %v, want a refusal", err)
	}

	err = authority.connect(t, nil)
	if err != nil {
		t.Errorf("a station without a certificate: %v", err)
	}
}

// A file that is not usable, or gone, does not replace the last lists.
func TestRevocations_KeepTheLastLists(t *testing.T) {
	t.Parallel()

	authority := newStationCA(t)
	revoked := authority.station(t)
	authority.publish(t, authority.list(t, time.Hour, stationSerial))

	for _, step := range []struct {
		change func()
		name   string
	}{
		{name: "a good file", change: func() {}},
		{name: "a bad file", change: func() {
			authority.publish(t, []byte("half a list"))
		}},
		{name: "the same bad file", change: func() {}},
		{name: "no file", change: func() {
			err := os.Remove(authority.crlFile)
			if err != nil {
				t.Fatal(err)
			}
		}},
	} {
		step.change()

		err := authority.connect(t, revoked)
		if !refused(err) {
			t.Errorf("%s: %v, want a refusal", step.name, err)
		}
	}

	const failures = 3

	if got := strings.Count(authority.logs.String(), cannotUse); got !=
		failures {
		t.Errorf("%d warnings, want %d: %s", got, failures, authority.logs)
	}
}

// The size and the modification time do not tell that a file is the same: some
// tools write every file with one fixed time.
func TestRevocations_SameSizeAndTime(t *testing.T) {
	t.Parallel()

	authority := newStationCA(t)
	station := authority.station(t)
	valid := authority.list(t, time.Hour, otherSerial)
	revoked := authority.list(t, time.Hour, stationSerial)

	// The length of an ECDSA signature changes from one to the next.
	for len(revoked) != len(valid) {
		revoked = authority.list(t, time.Hour, stationSerial)
	}

	authority.publish(t, valid)

	err := authority.connect(t, station)
	if err != nil {
		t.Fatalf(validRefused, err)
	}

	authority.writes--
	authority.publish(t, revoked)

	err = authority.connect(t, station)
	if !refused(err) {
		t.Errorf(notRefused, err)
	}
}

// Without a logger, a file that is not usable still keeps the last lists.
func TestRevocations_NoLogger(t *testing.T) {
	t.Parallel()

	authority := newStationCA(t)
	settings := tlsSettings(testCertFile, testKeyFile, authority.caFile)
	settings.StationCRLFile = authority.crlFile

	config, err := settings.TLSConfig(nil)
	if err != nil {
		t.Fatalf("TLSConfig: %v", err)
	}

	authority.config = config
	authority.publish(t, []byte("half a list"))

	err = authority.connect(t, authority.station(t))
	if err != nil {
		t.Errorf(validRefused, err)
	}
}

func TestSettings_TLSConfig_RevocationErrors(t *testing.T) {
	t.Parallel()

	for _, file := range []string{
		filepath.Join(t.TempDir(), "missing.pem"), testCertFile,
	} {
		settings := tlsSettings(testCertFile, testKeyFile, testCertFile)
		settings.StationCRLFile = file

		_, err := settings.TLSConfig(slog.Default())
		if err == nil ||
			!strings.Contains(err.Error(), "read station revocation lists") {
			t.Errorf("%s: error = %v", file, err)
		}
	}
}
