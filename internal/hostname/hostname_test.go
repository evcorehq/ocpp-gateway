//go:build !functional && !integration

package hostname_test

import (
	"strings"
	"testing"

	"github.com/evcorehq/ocpp-gateway/internal/hostname"
)

const (
	longestLabel = 63
	letter       = "a"
)

func TestValid(t *testing.T) {
	t.Parallel()

	label := strings.Repeat(letter, longestLabel)
	longest := strings.Join([]string{label, label, label, label[2:]}, ".")

	for name, want := range map[string]bool{
		"energia-sur.example.com": true,
		"localhost":               true,
		"3m.example.com":          true,
		label:                     true,
		longest:                   true,
		longest + letter:          false,
		label + letter:            false,
		"":                        false,
		".example.com":            false,
		"example.com.":            false,
		"a..example.com":          false,
		"-a.example.com":          false,
		"a-.example.com":          false,
		"A.example.com":           false,
		"a_b.example.com":         false,
		"../secret":               false,
		"energía.example.com":     false,
	} {
		if got := hostname.Valid(name); got != want {
			t.Errorf("Valid(%q) = %t, want %t", name, got, want)
		}
	}
}
