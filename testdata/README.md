# Test data

`cert.pem` and `key.pem` are a self-signed P-256 certificate for
`localhost` and its private key. They exist only for the tests: the key is
public, so never use it anywhere else. The certificate is also its own CA,
so the tests use it as the station CA bundle too.

Made with:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout key.pem -out cert.pem -days 36500 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=digitalSignature,keyCertSign" \
  -addext "extendedKeyUsage=serverAuth"
```
