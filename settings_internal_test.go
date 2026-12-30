//go:build !functional && !integration

package ocppgateway

import (
	"errors"
	"testing"
)

// errNoHost is the error of a host name lookup that fails.
var errNoHost = errors.New("no host")

func TestLoader_GatewayID_HostnameUnknown(t *testing.T) {
	t.Parallel()

	lookups := []func() (string, error){
		func() (string, error) { return "", errNoHost },
		func() (string, error) { return "", nil },
	}

	for _, lookup := range lookups {
		load := &loader{
			getenv:   func(string) string { return "" },
			hostname: lookup,
			errs:     nil,
		}

		if got := load.gatewayID(defaultStationListenAddress); got != "" {
			t.Errorf("gatewayID = %q, want empty", got)
		}

		if !errors.Is(errors.Join(load.errs...), ErrInvalidSettings) {
			t.Errorf("errors = %v, want ErrInvalidSettings", load.errs)
		}
	}
}
