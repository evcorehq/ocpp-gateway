# hostname

```go
import "github.com/evcorehq/ocpp-gateway/internal/hostname"
```

Only this module can import this package.

Package hostname checks host names (RFC 1123 section 2.1).

The gateway uses it for the names it takes from outside: the domain of the
operators in its settings, and the slug of an operator, which is one label of a
host name. A name is in lower case and has no dot at its end.

## Reference

| Name | What it is |
| --- | --- |
| [`Valid`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/internal/hostname#Valid) | Valid reports whether name is a host name in lower case, without the dot of the root at its end. |
| [`ValidLabel`](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/internal/hostname#ValidLabel) | ValidLabel reports whether label can be one part of a host name: lowercase letters, digits and hyphens, with no hyphen at either end. |

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/evcorehq/ocpp-gateway/internal/hostname).
This package is part of [`ocpp-gateway`](../../README.md).

_This file comes from the Go source: change the package comment or the example,
then run `make readmes`._
