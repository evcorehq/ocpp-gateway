//go:build !unit && !integration

package ocppgateway_test

import (
	"crypto/tls"
	"fmt"
	"log/slog"

	ocppgateway "github.com/evcorehq/ocpp-gateway"
)

// The station listener serves wss with a certificate chain and its key.
func ExampleSettings_TLSConfig() {
	environment := map[string]string{
		ocppgateway.EnvQueueURL:    "redis://localhost:6379/0",
		ocppgateway.EnvTLSCertFile: "testdata/cert.pem",
		ocppgateway.EnvTLSKeyFile:  "testdata/key.pem",
	}

	settings, err := ocppgateway.LoadSettings(
		func(name string) string { return environment[name] },
	)
	if err != nil {
		fmt.Println(err)

		return
	}

	config, err := settings.TLSConfig(slog.Default())
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(tls.VersionName(config.MinVersion))
	// Output: TLS 1.2
}
