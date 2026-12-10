# BazaCodex API

FastAPI backend for BazaCodex, streaming chat completions from Venice.ai.

## Environment

- `VENICE_API_KEY` — Venice API key
- `VENICE_MODEL` — Venice model identifier
- `CORS_ORIGINS` — comma-separated frontend origins (defaults to `*`)

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

The `POST /api/chat` endpoint emits SSE events named `delta`, `done`, and `error`.
