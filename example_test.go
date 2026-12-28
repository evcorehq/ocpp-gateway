//go:build !functional && !integration

package ocppgateway_test

import (
	"fmt"

	ocppgateway "github.com/evcorehq/ocpp-gateway"
)

// A program usually passes os.Getenv. This example passes a fixed map.
func ExampleLoadSettings() {
	values := map[string]string{
		"OCPP_QUEUE_URL": "redis://localhost:6379/0",
		"OCPP_LOG_LEVEL": "debug",
	}

	settings, err := ocppgateway.LoadSettings(
		func(name string) string { return values[name] },
	)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println("listen:", settings.StationListenAddress)
	fmt.Println("queue:", settings.QueueURL)
	fmt.Println("wss:", settings.TLSEnabled())
	fmt.Println("log level:", settings.LogLevel)
	// Output:
	// listen: :9000
	// queue: redis://localhost:6379/0
	// wss: false
	// log level: DEBUG
}

// LoadSettings reports every problem at once.
func ExampleLoadSettings_invalid() {
	_, err := ocppgateway.LoadSettings(func(string) string { return "" })
	fmt.Println(err)
	// Output:
	// invalid settings: OCPP_QUEUE_URL: is required
}
