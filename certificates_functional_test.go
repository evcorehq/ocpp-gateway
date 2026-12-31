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
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	// The ends of the file names of a certificate.
	certExtension = ".crt"
	keyExtension  = ".key"

	hostA       = "energia-sur.example.com"
	hostB       = "norte-2.example.com"
	baseHost    = "localhost"
	unusable    = "cannot use the certificate"
	ownerOnly   = 0o600
	firstSerial = 1
	nextSerial  = 2
	noWrites    = 0
	oneWarning  = 1
	leaf        = 0
)

// certFolder is a certificate folder and the listener configuration that
// reads it.
type certFolder struct {
	config *tls.Config
	logs   *bytes.Buffer
	path   string
	writes int
}

func newCertFolder(t *testing.T) *certFolder {
	t.Helper()

	folder := &certFolder{
		config: nil, logs: &bytes.Buffer{}, path: t.TempDir(), writes: noWrites,
	}
	settings := tlsSettings(testCertFile, testKeyFile, testCertFile)
	settings.TLSCertDir = folder.path

	config, err := settings.TLSConfig(
		slog.New(slog.NewTextHandler(folder.logs, nil)),
	)
	if err != nil {
		t.Fatalf("TLSConfig: %v", err)
	}

	folder.config = config

	return folder
}

// write stores one file with a modification time of its own, so a test does
// not depend on the clock of the file system.
func (f *certFolder) write(t *testing.T, name string, data []byte) {
	t.Helper()

	path := filepath.Join(f.path, name)

	err := os.WriteFile(path, data, ownerOnly)
	if err != nil {
		t.Fatal(err)
	}

	f.writes++
	modified := time.Now().Add(time.Duration(f.writes) * time.Second)

	err = os.Chtimes(path, modified, modified)
	if err != nil {
		t.Fatal(err)
	}
}

// pair is a certificate and its key, as PEM.
type pair struct {
	chain []byte
	key   []byte
}

// certificate returns a new certificate of host.
func certificate(
	t *testing.T, host string, serial int64,
) pair {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	//nolint:exhaustruct_v5 // The other fields do not matter here.
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject: pkix.Name{
			Organization: []string{"evcorehq"}, CommonName: host,
		},
		DNSNames:  []string{host},
		NotBefore: time.Now().Add(-time.Hour),
		NotAfter:  time.Now().Add(time.Hour),
	}

	raw, err := x509.CreateCertificate(
		rand.Reader, template, template, key.Public(), key,
	)
	if err != nil {
		t.Fatal(err)
	}

	rawKey, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	return pair{
		chain: pemOf("CERTIFICATE", raw),
		key:   pemOf("PRIVATE KEY", rawKey),
	}
}

func pemOf(kind string, data []byte) []byte {
	return pem.EncodeToMemory(
		&pem.Block{Type: kind, Headers: nil, Bytes: data},
	)
}

// served returns the certificate that a station gets for host.
func (f *certFolder) served(t *testing.T, host string) *x509.Certificate {
	t.Helper()

	station, gateway := net.Pipe()
	server := tls.Server(gateway, f.config)
	//nolint:exhaustruct_v5,gosec // The test compares the certificate itself.
	client := tls.Client(station, &tls.Config{
		ServerName: host, InsecureSkipVerify: true,
	})

	go func() { _ = server.HandshakeContext(t.Context()) }()

	err := client.HandshakeContext(t.Context())
	if err != nil {
		t.Fatalf("%s: handshake: %v", host, err)
	}

	defer func() {
		_ = station.Close()
		_ = gateway.Close()
	}()

	return client.ConnectionState().PeerCertificates[leaf]
}

func (f *certFolder) wantServed(
	t *testing.T, host, wantName string, wantSerial int64,
) {
	t.Helper()

	got := f.served(t, host)
	if got.Subject.CommonName != wantName ||
		wantName != baseHost && got.SerialNumber.Int64() != wantSerial {
		t.Errorf("%s: got the certificate %q number %d, want %q number %d",
			host, got.Subject.CommonName, got.SerialNumber,
			wantName, wantSerial)
	}
}

// A station gets the certificate of the exact host name that it connects to
// (OCPP 1.6 Security Whitepaper, A00.FR.412), also when the file arrives after
// the start.
func TestCertificateDir_ByHostName(t *testing.T) {
	t.Parallel()

	folder := newCertFolder(t)
	folder.wantServed(t, hostA, baseHost, firstSerial)

	for _, host := range []string{hostA, hostB} {
		files := certificate(t, host, firstSerial)
		folder.write(t, host+certExtension, files.chain)
		folder.write(t, host+keyExtension, files.key)
	}

	folder.wantServed(t, hostA, hostA, firstSerial)
	folder.wantServed(t, "Energia-Sur.Example.COM", hostA, firstSerial)
	folder.wantServed(t, hostB, hostB, firstSerial)
	folder.wantServed(t, "other.example.com", baseHost, firstSerial)
	folder.wantServed(t, "", baseHost, firstSerial)
	folder.wantServed(t, "../"+hostA, baseHost, firstSerial)
}

// The gateway keeps the old certificate until the new certificate and its key
// are both there.
func TestCertificateDir_Renewal(t *testing.T) {
	t.Parallel()

	folder := newCertFolder(t)
	files := certificate(t, hostA, firstSerial)
	folder.write(t, hostA+certExtension, files.chain)
	folder.write(t, hostA+keyExtension, files.key)
	folder.wantServed(t, hostA, hostA, firstSerial)

	files = certificate(t, hostA, nextSerial)
	folder.write(t, hostA+certExtension, files.chain)
	folder.wantServed(t, hostA, hostA, firstSerial)
	folder.wantServed(t, hostA, hostA, firstSerial)

	if got := strings.Count(folder.logs.String(), unusable); got != oneWarning {
		t.Errorf("%d warnings, want one for each change", got)
	}

	folder.write(t, hostA+keyExtension, files.key)
	folder.wantServed(t, hostA, hostA, nextSerial)

	err := os.Remove(filepath.Join(folder.path, hostA+certExtension))
	if err != nil {
		t.Fatal(err)
	}

	folder.wantServed(t, hostA, baseHost, firstSerial)
}

// A file without its other half gives the base certificate and one warning.
func TestCertificateDir_HalfAPair(t *testing.T) {
	t.Parallel()

	for _, extension := range []string{certExtension, keyExtension} {
		folder := newCertFolder(t)
		files := map[string][]byte{
			certExtension: certificate(t, hostA, firstSerial).chain,
			keyExtension:  certificate(t, hostA, firstSerial).key,
		}

		folder.write(t, hostA+extension, files[extension])
		folder.wantServed(t, hostA, baseHost, firstSerial)
		folder.wantServed(t, hostA, baseHost, firstSerial)

		got := strings.Count(folder.logs.String(), unusable)
		if got != oneWarning {
			t.Errorf("only %s: %d warnings, want one", extension, got)
		}
	}
}

// The gateway may not read a key file at first. The correction of the
// permission does not change the time or the size of the file, but the next
// handshake uses the certificate.
func TestCertificateDir_PermissionCorrected(t *testing.T) {
	t.Parallel()

	const nobody = 0

	folder := newCertFolder(t)
	files := certificate(t, hostA, firstSerial)
	folder.write(t, hostA+certExtension, files.chain)
	folder.write(t, hostA+keyExtension, files.key)

	key := filepath.Join(folder.path, hostA+keyExtension)

	err := os.Chmod(key, nobody)
	if err != nil {
		t.Fatal(err)
	}

	_, err = os.ReadFile(key) //nolint:gosec // The test wrote the file.
	if err == nil {
		t.Skip("this user can read every file")
	}

	folder.wantServed(t, hostA, baseHost, firstSerial)

	err = os.Chmod(key, ownerOnly)
	if err != nil {
		t.Fatal(err)
	}

	folder.wantServed(t, hostA, hostA, firstSerial)
}

// The rules for the client certificates do not depend on the host name.
func TestCertificateDir_KeepsTheStationCAs(t *testing.T) {
	t.Parallel()

	folder := newCertFolder(t)
	files := certificate(t, hostA, firstSerial)
	folder.write(t, hostA+certExtension, files.chain)
	folder.write(t, hostA+keyExtension, files.key)

	//nolint:exhaustruct_v5 // Only the host name matters.
	config, err := folder.config.GetConfigForClient(
		&tls.ClientHelloInfo{ServerName: hostA},
	)
	if err != nil {
		t.Fatal(err)
	}

	if config.ClientAuth != folder.config.ClientAuth ||
		!config.ClientCAs.Equal(folder.config.ClientCAs) {
		t.Error("the certificate of a host name changes the station CAs")
	}

	if config.VerifyConnection == nil {
		t.Error("the certificate of a host name drops the revocation lists")
	}
}

func TestCertificateDir_Missing(t *testing.T) {
	t.Parallel()

	settings := tlsSettings(testCertFile, testKeyFile, "")
	settings.TLSCertDir = filepath.Join(t.TempDir(), "missing")

	_, err := settings.TLSConfig(slog.Default())
	if err == nil || !strings.Contains(err.Error(), "certificate folder") {
		t.Errorf("error = %v, want the missing folder", err)
	}
}
