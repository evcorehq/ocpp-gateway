//go:build !functional && !integration

package ocppgateway_test

import (
	"fmt"

	ocppgateway "github.com/evcorehq/ocpp-gateway"
)

// A program usually passes os.Getenv. This example passes a fixed map.
func ExampleLoadSettings() {
	values := map[string]string{
		"OCPP_DATABASE_URL":  "postgres://localhost:5432/ocpp",
		"OCPP_TLS_CERT_FILE": "gateway.pem",
		"OCPP_TLS_KEY_FILE":  "gateway-key.pem",
		"OCPP_LOG_LEVEL":     "debug",
	}

	settings, err := ocppgateway.LoadSettings(
		func(name string) string { return values[name] },
	)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println("listen:", settings.StationListenAddress)
	fmt.Println("queue in PostgreSQL:", settings.QueueURL == nil)
	fmt.Println("certificate:", settings.TLSCertFile)
	fmt.Println("log level:", settings.LogLevel)
	// Output:
	// listen: :9000
	// queue in PostgreSQL: true
	// certificate: gateway.pem
	// log level: DEBUG
}

// LoadSettings reports every problem at once.
func ExampleLoadSettings_invalid() {
	_, err := ocppgateway.LoadSettings(func(string) string { return "" })
	fmt.Println(err)
	// Output:
	// invalid settings: OCPP_DATABASE_URL: is required
	// invalid settings: OCPP_TLS_CERT_FILE: is required
	// invalid settings: OCPP_TLS_KEY_FILE: is required
}
