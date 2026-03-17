#!/usr/bin/env bash
# gen_certs.sh — Generate all TLS certificates for FluxTrain Simulation
# Creates a self-signed CA, broker cert, and one client cert per identity.

set -euo pipefail

CERTS_DIR="certs"
DAYS=365
COUNTRY="DE"
ORG="FlixTrain-Sim"

# All client identities that need certificates
TRAINS=(train_01 train_02 train_03 fault_engine dashboard)

mkdir -p "$CERTS_DIR"

echo "=== Generating CA ==="
openssl genrsa -out "$CERTS_DIR/ca.key" 4096 2>/dev/null
openssl req -new -x509 -days "$DAYS" \
  -key "$CERTS_DIR/ca.key" \
  -out "$CERTS_DIR/ca.crt" \
  -subj "/C=$COUNTRY/O=$ORG/CN=FluxTrain-CA" 2>/dev/null
echo "Created CA: $CERTS_DIR/ca.crt"

echo ""
echo "=== Generating broker certificate ==="
openssl genrsa -out "$CERTS_DIR/broker.key" 2048 2>/dev/null
openssl req -new \
  -key "$CERTS_DIR/broker.key" \
  -out "$CERTS_DIR/broker.csr" \
  -subj "/C=$COUNTRY/O=$ORG/CN=localhost" 2>/dev/null

# Broker cert needs SAN for localhost
cat > "$CERTS_DIR/broker_ext.cnf" <<EOF
[req]
req_extensions = v3_req
[v3_req]
subjectAltName = @alt_names
[alt_names]
DNS.1 = localhost
IP.1 = 127.0.0.1
EOF

openssl x509 -req -days "$DAYS" \
  -in "$CERTS_DIR/broker.csr" \
  -CA "$CERTS_DIR/ca.crt" \
  -CAkey "$CERTS_DIR/ca.key" \
  -CAcreateserial \
  -extfile "$CERTS_DIR/broker_ext.cnf" \
  -extensions v3_req \
  -out "$CERTS_DIR/broker.crt" 2>/dev/null
echo "Created broker cert: $CERTS_DIR/broker.crt"

echo ""
echo "=== Generating client certificates ==="
for ID in "${TRAINS[@]}"; do
  openssl genrsa -out "$CERTS_DIR/${ID}.key" 2048 2>/dev/null
  openssl req -new \
    -key "$CERTS_DIR/${ID}.key" \
    -out "$CERTS_DIR/${ID}.csr" \
    -subj "/C=$COUNTRY/O=$ORG/CN=${ID}" 2>/dev/null
  openssl x509 -req -days "$DAYS" \
    -in "$CERTS_DIR/${ID}.csr" \
    -CA "$CERTS_DIR/ca.crt" \
    -CAkey "$CERTS_DIR/ca.key" \
    -CAcreateserial \
    -out "$CERTS_DIR/${ID}.crt" 2>/dev/null
  echo "Created cert for ${ID}: CN=${ID}"
done

# Clean up CSR and extension files
rm -f "$CERTS_DIR"/*.csr "$CERTS_DIR/broker_ext.cnf"

echo ""
echo "=== Certificate summary ==="
for f in "$CERTS_DIR"/*.crt; do
  CN=$(openssl x509 -noout -subject -in "$f" 2>/dev/null | sed 's/.*CN=//')
  EXPIRY=$(openssl x509 -noout -enddate -in "$f" 2>/dev/null | sed 's/notAfter=//')
  printf "  %-30s CN=%-20s expires %s\n" "$(basename "$f")" "$CN" "$EXPIRY"
done

echo ""
echo "Done. Start the broker with:  mosquitto -c mosquitto.conf -v"
