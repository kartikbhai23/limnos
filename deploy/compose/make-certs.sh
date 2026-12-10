#!/bin/sh
# Creates a development-only private CA and certificates for the Quack servers and the edge, once,
# and again when the names a certificate must cover change.
# shortcut: one long-lived dev CA; production installs bring their own certificates (Helm Secrets or cert-manager).
set -eu
cd /tls
if [ ! -f ca.pem ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 365 -subj "/CN=limnos-dev-ca"
  chmod 600 ca.key
  chmod 644 ca.pem
fi

# issue <name> <common name> <subjectAltName>
issue() {
  if [ -f "$1.pem" ] && [ "$(cat "$1.san" 2>/dev/null)" = "$3" ]; then
    echo "$1 certificate already exists"
    return
  fi
  openssl req -newkey rsa:2048 -nodes -keyout "$1.key" -out "$1.csr" -subj "/CN=$2"
  printf 'subjectAltName=%s\n' "$3" > "$1.cnf"
  openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -out "$1.pem" -days 365 -extfile "$1.cnf"
  rm "$1.csr" "$1.cnf"
  chmod 600 "$1.key"
  chmod 644 "$1.pem"
  echo "$3" > "$1.san"
  echo "$1 certificate created for $3"
}

# One certificate for every Quack server, listed in QUACK_HOSTS separated by commas.
issue server "${QUACK_HOSTS%%,*}" "DNS:$(echo "$QUACK_HOSTS" | sed 's/,/,DNS:/g')"
chown 10001:10001 server.key server.pem
# The edge, as clients on this machine (localhost) and in the stack (edge) reach it.
issue edge "${EDGE_HOST:-localhost}" "DNS:localhost,IP:127.0.0.1,DNS:edge${EDGE_HOST:+,DNS:$EDGE_HOST}"
