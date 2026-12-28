// Package hostname checks host names (RFC 1123 section 2.1).
//
// The gateway uses it for the names it takes from outside: the domain of the
// operators in its settings, and the slug of an operator, which is one label of
// a host name. A name is in lower case and has no dot at its end.
package hostname

import "strings"

const (
	// maxName is the longest host name, and maxLabel the longest label
	// (RFC 1035 section 2.3.4). The dot of the root is not counted.
	maxName  = 253
	maxLabel = 63
)

// Valid reports whether name is a host name in lower case, without the dot
// of the root at its end.
func Valid(name string) bool {
	if len(name) > maxName {
		return false
	}

	for label := range strings.SplitSeq(name, ".") {
		if !ValidLabel(label) {
			return false
		}
	}

	return true
}

// ValidLabel reports whether label can be one part of a host name: lowercase
// letters, digits and hyphens, with no hyphen at either end.
func ValidLabel(label string) bool {
	if label == "" || len(label) > maxLabel {
		return false
	}

	if strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
		return false
	}

	return !strings.ContainsFunc(label, outside)
}

// outside reports whether char cannot be in a label.
func outside(char rune) bool {
	return char != '-' && (char < '0' || char > '9') &&
		(char < 'a' || char > 'z')
}
