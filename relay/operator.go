package relay

import (
	"net"
	"net/http"
	"strings"

	"github.com/evcorehq/ocpp-gateway/internal/hostname"
	"github.com/evcorehq/ocppapi/gateway"
	ocppjws "github.com/evcorehq/ocppj-ws"
)

// operator returns the slug of the operator whose endpoint URL the station
// uses (ADR 0040 of evcorehq/ocpp). host is the Host header.
//
// A host name outside domain belongs to the default operator. A name below
// domain that cannot be a slug gives 404, as an unknown station does (OCPP-J
// 1.6 section 3.2). The core decides whether the operator exists.
func operator(host, domain string) (string, error) {
	if domain == "" {
		return gateway.DefaultOperator, nil
	}

	name, _, err := net.SplitHostPort(host)
	if err != nil {
		// The header has no port.
		name = host
	}

	name = strings.ToLower(strings.TrimSuffix(name, "."))

	slug, below := strings.CutSuffix(name, "."+domain)
	if !below {
		return gateway.DefaultOperator, nil
	}

	if !hostname.ValidLabel(slug) {
		return "", &ocppjws.RefusalError{StatusCode: http.StatusNotFound}
	}

	return slug, nil
}
