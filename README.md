# Lead Intake & Triage Pipeline
Live app: https://lead-triage-j9x1.onrender.com (no login)

## Test the webhook
curl -X POST https://https://lead-triage-j9x1.onrender.com/api/ingest -H "Content-Type: application/json" \
  -d '{"source":"email","raw_text":"Hi, I am Neha from FreightPulse (freightpulse.com). We need help automating orders, budget $10k. neha@freightpulse.com"}'

Empty/missing/non-string `raw_text` returns 400 `{"error": "..."}`.

## Stack
Node/Express + Postgres (Neon/Supabase) + Groq LLM + Zod validation. Frontend is plain HTML served by Express.

## Run locally
cp .env.example .env (fill it), then `export $(cat .env | xargs) && npm i && npm start`

## Env vars
DATABASE_URL, GROQ_API_KEY, optional LLM_MODEL. Keys live only on the server.
