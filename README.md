# Voice AI Orchestration with Bolna

Production-ready async orchestration service based on Bolna patterns, integrating:
- Telephony: Vobiz (`VobizAdapter`)
- STT: Sarvam (`SarvamSTTAdapter`)
- TTS: Cartesia (`CartesiaTTSAdapter`)
- LLM: Groq Llama 70B (`GroqLlamaAdapter`)

## Project Layout

```text
voice-ai-bolna/
  app/
    orchestration/
      main.py
      session_manager.py
      router.py
      call_handlers.py
    providers/
      vobiz_adapter.py
      sarvam_stt.py
      cartesia_tts.py
      groq_llama.py
    utils/
      async_helpers.py
      config.py
      system_metrics.py
    tests/
      test_vobiz.py
      test_stt.py
      test_tts.py
      test_llm.py
      test_circuit_breaker.py
      test_stress.py
  .github/workflows/ci.yml
  .env.sample
  Dockerfile
  Dockerfile.prod
  scripts/
    run_local.sh
    build_prod.sh
    test.sh
    load_simulation.py
  requirements.txt
  pyproject.toml
```

## Prerequisites

- Python 3.11+
- `pip`
- Provider API keys for Vobiz, Sarvam, Cartesia, and Groq

## Setup

```bash
cd voice-ai-bolna
python3.11 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
cp .env.sample .env
```

Export env values:

```bash
set -a
source .env
set +a
```

## Run Locally

```bash
./scripts/run_local.sh
```

## API Contract (Lovable Integration)

- Base path: `/v1`
- Auth for all `/v1/*` endpoints:
  - Header: `Authorization: Bearer <API_BEARER_TOKEN>`
- Admin endpoints (`/runtime`, `/runtime/tenants/*`, `/metrics`):
  - Header: `X-Admin-API-Key: <ADMIN_API_KEY>`

### Create Agent

- `POST /v1/agents`
- Request JSON:

```json
{
  "agent_id": "uuid-from-lovable-db",
  "tenant_id": "uuid",
  "name": "Sales Agent",
  "system_prompt": "You are a helpful sales agent...",
  "welcome_message": "Hello, how can I help you?",
  "llm": {
    "provider": "groq",
    "model": "llama-3.3-70b-versatile",
    "max_tokens": 150,
    "temperature": 0.1
  },
  "tts": {
    "provider": "elevenlabs",
    "model": "eleven_turbo_v2_5",
    "voice": "Nila",
    "voice_id": "V9LCAAi4tTlqe9JadbCo"
  },
  "stt": {
    "provider": "deepgram",
    "model": "nova-3",
    "language": "hi"
  },
  "call_config": {
    "hangup_after_silence": 10,
    "max_duration": 90,
    "interruption_words": 2,
    "backchanneling": false,
    "voicemail_detection": false
  }
}
```

- Response `201`:

```json
{
  "success": true,
  "agent_id": "uuid-from-lovable-db",
  "status": "ready"
}
```

### Update Agent

- `PUT /v1/agents/{agent_id}`
- Request JSON: same as create (full payload)
- Response `200`:

```json
{
  "success": true,
  "agent_id": "uuid-from-lovable-db",
  "status": "updated"
}
```

### Get Agent

- `GET /v1/agents/{agent_id}`
- Response `200`:

```json
{
  "agent_id": "uuid-from-lovable-db",
  "tenant_id": "uuid",
  "name": "Sales Agent",
  "system_prompt": "...",
  "welcome_message": "...",
  "llm": { "provider": "groq", "model": "llama-3.3-70b-versatile", "max_tokens": 150, "temperature": 0.1 },
  "tts": { "provider": "elevenlabs", "model": "eleven_turbo_v2_5", "voice": "Nila", "voice_id": "V9LCAAi4tTlqe9JadbCo" },
  "stt": { "provider": "deepgram", "model": "nova-3", "language": "hi" },
  "call_config": { "hangup_after_silence": 10, "max_duration": 90, "interruption_words": 2, "backchanneling": false, "voicemail_detection": false },
  "status": "ready"
}
```

### Delete Agent

- `DELETE /v1/agents/{agent_id}`
- Response `200`:

```json
{ "success": true }
```

### Make Outbound Call

- `POST /v1/calls`
- Request JSON:

```json
{
  "agent_id": "uuid",
  "tenant_id": "uuid",
  "phone_number": "+919876543210",
  "from_number": "+911234567890",
  "campaign_id": "uuid-or-null"
}
```

- Response `201`:

```json
{
  "success": true,
  "call_id": "call-uuid",
  "status": "initiated"
}
```

### Get Call Status / History

- `GET /v1/calls/{call_id}`
- Response `200`:

```json
{
  "call_id": "call-uuid",
  "agent_id": "uuid",
  "status": "completed",
  "duration": 94,
  "transcript": "Agent: Hello...\\nUser: Hi...",
  "recording_url": "https://...",
  "sentiment": "positive",
  "cost": 0.12,
  "created_at": "2026-02-27 21:00:00"
}
```

### Outbound Webhook (Server -> Lovable)

- Config via env:
  - `OUTBOUND_WEBHOOK_URL=https://<supabase-url>/functions/v1/call-webhook`
  - `OUTBOUND_WEBHOOK_SECRET=<shared_secret>`
- Headers sent:
  - `X-Webhook-Secret: <shared_secret>`
  - `Content-Type: application/json`
- Payload shape:

```json
{
  "event": "call.completed",
  "call_id": "call-uuid",
  "agent_id": "uuid",
  "tenant_id": "uuid",
  "phone_number": "+919876543210",
  "duration": 94,
  "transcript": "...",
  "recording_url": "https://...",
  "sentiment": "positive",
  "cost": 0.12,
  "campaign_id": "uuid-or-null"
}
```

- Emitted events:
  - `call.started`
  - `call.ringing`
  - `call.answered`
  - `call.completed`
  - `call.failed`

Health check:

```bash
curl http://localhost:8000/health
```

Prometheus metrics:

```bash
curl -H "X-Admin-API-Key: $ADMIN_API_KEY" http://localhost:8000/metrics
```

Runtime dashboard snapshot:

```bash
curl -H "X-Admin-API-Key: $ADMIN_API_KEY" http://localhost:8000/runtime
```

Tenant usage summary (last 60 minutes by default):

```bash
curl -H "X-Admin-API-Key: $ADMIN_API_KEY" \
  "http://localhost:8000/runtime/tenants/acme?minutes=60"
```

## Vobiz Webhook Example

```bash
ts=$(date +%s)
body='{"call_id":"call-1","event_type":"call.started","payload":{}}'
sig=$(printf "%s.%s" "$ts" "$body" | \
  openssl dgst -sha256 -hmac "$WEBHOOK_SECRET" | awk '{print $2}')

curl -X POST http://localhost:8000/webhooks/vobiz \
  -H "Content-Type: application/json" \
  -H "X-Vobiz-Timestamp: $ts" \
  -H "X-Vobiz-Signature: $sig" \
  -H "X-Vobiz-Event-Id: evt-1" \
  -d "$body"
```

Audio event example:

```bash
ts=$(date +%s)
body='{"call_id":"call-1","tenant_id":"acme","campaign_id":"renewals-q1","event_type":"media.audio","payload":{"audio":"hello"}}'
sig=$(printf "%s.%s" "$ts" "$body" | \
  openssl dgst -sha256 -hmac "$WEBHOOK_SECRET" | awk '{print $2}')

curl -X POST http://localhost:8000/webhooks/vobiz \
  -H "Content-Type: application/json" \
  -H "X-Vobiz-Timestamp: $ts" \
  -H "X-Vobiz-Signature: $sig" \
  -H "X-Vobiz-Event-Id: evt-2" \
  -d "$body"
```

## Testing

```bash
./scripts/test.sh
```

Stress test:

```bash
pytest -q app/tests/test_stress.py
```

## Docker

Local image:

```bash
docker build -t voice-ai-bolna:local .
docker run --env-file .env -p 8000:8000 voice-ai-bolna:local
```

Production image:

```bash
./scripts/build_prod.sh
```

## Load Simulation Plan

Run staged synthetic load (default: `50x600,100x600,200x300`):

```bash
python scripts/load_simulation.py
```

Custom plan example:

```bash
python scripts/load_simulation.py --plan "50x60,100x60,200x30"
```

Each stage prints:
- concurrency
- elapsed duration
- iteration rounds
- generated audio frame count
- RSS memory in MB
- event loop lag in ms

## Concurrency and Reliability

- `BoundedExecutor` caps concurrent call processing.
- `/v1/*` endpoints use Bearer auth via `API_BEARER_TOKEN`.
- admin endpoints (`/runtime`, `/runtime/tenants/*`, `/metrics`) require `X-Admin-API-Key`.
- webhook signature validation (`X-Vobiz-Timestamp` + `X-Vobiz-Signature`) plus replay/idempotency guard (`X-Vobiz-Event-Id`).
- campaign isolation limits:
  - `MAX_CONCURRENCY_PER_CAMPAIGN`
  - `MAX_CALLS_PER_MINUTE_PER_CAMPAIGN`
- `retry_async` provides transient-failure retries around STT/LLM/TTS/telephony sends.
- `AsyncCircuitBreaker` isolates provider failures/rate limits and avoids cascading collapse.
- max call duration cap (`MAX_CALL_DURATION_SECONDS`) prevents runaway costs.
- token cap (`MAX_TOKENS_PER_CALL`) and cost cap (`MAX_COST_PER_CALL_USD`) auto-terminate expensive calls.
- low-cardinality aggregate token metrics are exposed (`global`, `rolling_1m`, `avg`, `p95`) without `call_id` labels.
- per-call token usage and estimated cost are logged on session end.
- finalized call usage is persisted to SQLite (`USAGE_DB_PATH`) for tenant-level reporting.
- All I/O paths are async (`httpx.AsyncClient`, async iterators, FastAPI async handlers).

## Notes on Bolna Integration

This project uses Bolna as the orchestration foundation dependency and follows adapter-based provider abstraction so services can be replaced without orchestration rewrites.
