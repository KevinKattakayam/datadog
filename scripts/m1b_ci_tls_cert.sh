#!/usr/bin/env bash
set -euo pipefail
# Task-only test CA and broker identity; no reusable keys enter the repository.
root=${1:?task root}
evidence=${2:?evidence directory}
[[ -d "$root" && ! -L "$root" ]] || { echo 'invalid task root' >&2; exit 2; }
umask 077
mkdir "$root/tls" "$root/broker-tls"
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 1 \
  -subj '/CN=m1b-task-ca' -addext 'basicConstraints=critical,CA:TRUE' \
  -keyout "$root/tls/ca.key" -out "$root/tls/ca.crt" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -sha256 -subj '/CN=localhost' \
  -keyout "$root/tls/server.key" -out "$root/tls/server.csr" >/dev/null 2>&1
printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n' > "$root/tls/server.ext"
openssl x509 -req -sha256 -days 1 -in "$root/tls/server.csr" \
  -CA "$root/tls/ca.crt" -CAkey "$root/tls/ca.key" -CAcreateserial \
  -extfile "$root/tls/server.ext" -out "$root/tls/server.crt" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 1 \
  -subj '/CN=untrusted-test-ca' -keyout "$root/tls/untrusted.key" \
  -out "$root/tls/untrusted.crt" >/dev/null 2>&1
python3 - "$root/tls/keystore.password" <<'PY'
import pathlib,secrets,sys
pathlib.Path(sys.argv[1]).write_text(secrets.token_urlsafe(24)+'\n')
PY
openssl pkcs12 -export -name kafka -inkey "$root/tls/server.key" \
  -in "$root/tls/server.crt" -certfile "$root/tls/ca.crt" \
  -out "$root/tls/server.p12" -passout "file:$root/tls/keystore.password" >/dev/null 2>&1
openssl x509 -in "$root/tls/server.crt" -noout -subject -issuer -dates -ext subjectAltName > "$evidence/certificate-metadata.txt"
openssl verify -CAfile "$root/tls/ca.crt" -verify_hostname localhost "$root/tls/server.crt" > "$evidence/certificate-verification.txt"
if openssl verify -CAfile "$root/tls/ca.crt" -verify_hostname 127.0.0.1 "$root/tls/server.crt" >/dev/null 2>&1; then
  echo 'certificate unexpectedly valid for IP hostname' >&2; exit 1
fi
if openssl verify -CAfile "$root/tls/untrusted.crt" -verify_hostname localhost "$root/tls/server.crt" >/dev/null 2>&1; then
  echo 'certificate unexpectedly valid under untrusted CA' >&2; exit 1
fi
printf 'untrusted_ca=rejected wrong_hostname=rejected\n' >> "$evidence/certificate-verification.txt"
cp "$root/tls/server.p12" "$root/tls/ca.crt" "$root/tls/keystore.password" "$root/broker-tls/"
chmod 0750 "$root/broker-tls"; chmod 0640 "$root/broker-tls/server.p12" "$root/broker-tls/keystore.password"
chmod 0644 "$root/broker-tls/ca.crt" "$root/tls/ca.crt" "$root/tls/untrusted.crt"
