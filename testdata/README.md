# Test data

`cert.pem` and `key.pem` hold two self-signed certificates for `localhost`,
one ECDSA P-256 and one RSA 2048, and their private keys. They exist only for
the tests: the keys are public, so never use them anywhere else. Each
certificate is also its own CA, so the tests use the file as the station CA
bundle too.

Made with:

```sh
make_pair() {
  openssl req -x509 -newkey "$@" -nodes -keyout one.key -out one.crt \
    -days 36500 -subj "/O=evcorehq/CN=localhost" \
    -addext "subjectAltName=DNS:localhost" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=digitalSignature,keyEncipherment,keyCertSign" \
    -addext "extendedKeyUsage=serverAuth"
  cat one.crt >> cert.pem
  cat one.key >> key.pem
  rm one.crt one.key
}

rm -f cert.pem key.pem
make_pair ec -pkeyopt ec_paramgen_curve:prime256v1
make_pair rsa:2048
```
