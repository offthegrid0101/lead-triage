# DECISIONS
**Architecture.** One Express service on Render serves the static UI and the API; Postgres (Neon) holds leads, settings and a JSON audit trace per lead. Pipeline: validate -> dedupe -> Groq extraction (Zod) -> live DNS/HTTP enrichment -> deterministic `route()` -> optional outbound webhook. The LLM never decides status.

**Batch concurrency.** CSV rows run through a global gate of 3 in-flight leads; Groq 429s honour Retry-After with exponential backoff (4 tries). Each row has its own try/catch, so bad rows become ERROR/DUPLICATE and the rest continue. The client polls /api/batch/:id for progress. Limitation: batch progress is in memory (lost on restart); the leads themselves are persisted.

**Deduplication.** SHA-256 of lowercased, whitespace-collapsed raw_text with a UNIQUE index. Same text from UI, CSV or webhook returns the existing lead (`duplicate: true`); the ON CONFLICT insert also covers concurrent races. Trade-off: near-duplicates with different wording are not caught.

**LLM reliability.** JSON mode + Zod parse; on bad JSON, schema failure, timeout (20s) or HTTP error it retries with backoff. After 4 failures it uses a regex fallback and forces NEEDS_REVIEW, so no lead is dropped. Code also nulls emails that do not literally appear in the raw text and recomputes missing_fields.

**Security.** API keys are server-side env vars only. Inputs are size-limited and type-checked; CSV headers validated; UI escapes all untrusted text. Website checks and the outbound webhook use an SSRF guard: http/https only, DNS-resolve first, block private/loopback/link-local IPs, re-check every redirect hop, 5s timeout.

**Real bug fixed.** Uploading 40 rows at once triggered Groq 429s and rows fell to the fallback path. Fixed by lowering concurrency to 3 and adding Retry-After backoff.

**Next with 2 more weeks.** Pin the resolved IP to defeat DNS rebinding, per-IP rate limiting on the open endpoints, a persistent job queue for batches, fuzzy dedupe, webhook auto-retry with backoff, tests.
