#!/bin/sh
set -eu

API_BASE="${RABBITMQ_API_URL:-http://rabbitmq:15672/api}"
VHOST="${RABBITMQ_VHOST:-clm}"
ADMIN_USER="${RABBITMQ_ADMIN_USER:-clm_admin}"
ADMIN_PASS="${RABBITMQ_ADMIN_PASSWORD:?RABBITMQ_ADMIN_PASSWORD is required}"
GW_USER="${RABBITMQ_GATEWAY_USER:-clm_gateway}"
GW_PASS="${RABBITMQ_GATEWAY_PASSWORD:?RABBITMQ_GATEWAY_PASSWORD is required}"
PROC_USER="${RABBITMQ_PROCESSOR_USER:-clm_processor}"
PROC_PASS="${RABBITMQ_PROCESSOR_PASSWORD:?RABBITMQ_PROCESSOR_PASSWORD is required}"
RETRY_TTL_MS="${RABBITMQ_RETRY_TTL_MS:-10000}"

echo "[rabbitmq-init] Waiting for RabbitMQ Management API at ${API_BASE}..."
until curl -sf -u "${ADMIN_USER}:${ADMIN_PASS}" "${API_BASE}/overview" >/dev/null; do
    sleep 1
done

api_put() {
    path="$1"
    body="$2"
    curl -sf -u "${ADMIN_USER}:${ADMIN_PASS}" \
        -X PUT \
        -H "Content-Type: application/json" \
        -d "${body}" \
        "${API_BASE}${path}" >/dev/null
}

api_post() {
    path="$1"
    body="$2"
    curl -sf -u "${ADMIN_USER}:${ADMIN_PASS}" \
        -X POST \
        -H "Content-Type: application/json" \
        -d "${body}" \
        "${API_BASE}${path}" >/dev/null
}

echo "[rabbitmq-init] Ensuring vhost '${VHOST}' and least-privilege users..."
api_put "/vhosts/${VHOST}" '{}'
api_put "/permissions/${VHOST}/${ADMIN_USER}" '{"configure":".*","write":".*","read":".*"}'

# Gateway: publish-only to clm.logs.exchange (+ passive read check), zero configure/queue access
api_put "/users/${GW_USER}" "{\"password\":\"${GW_PASS}\",\"tags\":\"\"}"
api_put "/permissions/${VHOST}/${GW_USER}" '{"configure":"^$","write":"^clm\\.logs\\.exchange$","read":"^clm\\.logs\\.exchange$"}'

# Processor: consume log queues + publish to retry/DLX exchanges, zero configure access
api_put "/users/${PROC_USER}" "{\"password\":\"${PROC_PASS}\",\"tags\":\"\"}"
api_put "/permissions/${VHOST}/${PROC_USER}" '{"configure":"^$","write":"^(clm\\.logs\\.retry\\.exchange|clm\\.logs\\.dlx)$","read":"^(clm\\.logs\\.queue|clm\\.logs\\.error\\.queue|clm\\.logs\\.dlq|clm\\.logs\\.retry\\.queue)$"}'

# Remove default guest account if it exists
curl -s -u "${ADMIN_USER}:${ADMIN_PASS}" -X DELETE "${API_BASE}/users/guest" >/dev/null || true

echo "[rabbitmq-init] Declaring durable exchanges, queues, retry queue, and DLQ..."

# Durable Exchanges
api_put "/exchanges/${VHOST}/clm.logs.exchange" '{"type":"topic","durable":true,"auto_delete":false}'
api_put "/exchanges/${VHOST}/clm.logs.dlx" '{"type":"direct","durable":true,"auto_delete":false}'
api_put "/exchanges/${VHOST}/clm.logs.retry.exchange" '{"type":"topic","durable":true,"auto_delete":false}'

# Durable Dead-Letter Queue
api_put "/queues/${VHOST}/clm.logs.dlq" '{"durable":true,"auto_delete":false}'

# Durable Primary & Error Queues (dead-letter to clm.logs.dlx on Nack(requeue=false))
api_put "/queues/${VHOST}/clm.logs.queue" '{"durable":true,"auto_delete":false,"arguments":{"x-dead-letter-exchange":"clm.logs.dlx","x-dead-letter-routing-key":"logs.dlq"}}'
api_put "/queues/${VHOST}/clm.logs.error.queue" '{"durable":true,"auto_delete":false,"arguments":{"x-dead-letter-exchange":"clm.logs.dlx","x-dead-letter-routing-key":"logs.dlq"}}'

# Durable Delayed Retry Queue (TTL expiry dead-letters back to clm.logs.exchange preserving original routing key)
api_put "/queues/${VHOST}/clm.logs.retry.queue" "{\"durable\":true,\"auto_delete\":false,\"arguments\":{\"x-message-ttl\":${RETRY_TTL_MS},\"x-dead-letter-exchange\":\"clm.logs.exchange\"}}"

# Bindings
api_post "/bindings/${VHOST}/e/clm.logs.exchange/q/clm.logs.queue" '{"routing_key":"logs.application"}'
api_post "/bindings/${VHOST}/e/clm.logs.exchange/q/clm.logs.queue" '{"routing_key":"logs.audit"}'
api_post "/bindings/${VHOST}/e/clm.logs.exchange/q/clm.logs.error.queue" '{"routing_key":"logs.error"}'
api_post "/bindings/${VHOST}/e/clm.logs.dlx/q/clm.logs.dlq" '{"routing_key":"logs.dlq"}'
api_post "/bindings/${VHOST}/e/clm.logs.retry.exchange/q/clm.logs.retry.queue" '{"routing_key":"#"}'

echo "[rabbitmq-init] Topology and least-privilege credentials configured successfully."
