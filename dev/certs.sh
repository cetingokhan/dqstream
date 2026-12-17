#!/bin/sh
# Makes the certificates of the secured listener of the development Kafka, once. They are only
# for tests on this machine and are never committed.
set -eu
cd /certs
[ -f broker.pem ] && exit 0

openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=dqstream-dev-ca" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=kafka" -keyout broker.key -out broker.csr 2>/dev/null
printf 'subjectAltName=DNS:kafka\nextendedKeyUsage=serverAuth\n' >broker.ext
openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 3650 \
    -extfile broker.ext -out broker.crt 2>/dev/null
cat broker.key broker.crt ca.pem >broker.pem.new
# Kafka runs as another user and has to read it.
chmod 644 ca.pem broker.pem.new
mv broker.pem.new broker.pem
