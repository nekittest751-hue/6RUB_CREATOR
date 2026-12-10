import json
import logging
import os
from typing import Literal

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("bazacodex")

VENICE_API_KEY = os.getenv("VENICE_API_KEY", "")
VENICE_MODEL = os.getenv("VENICE_MODEL", "")
VENICE_URL = "https://api.venice.ai/api/v1/chat/completions"

SYSTEM_PROMPT = """Ты — BazaCodex, автономный ИИ-программист.
Создавай качественные проекты и возвращай каждый файл в формате:
<file path="путь/к/файлу.ext">
полное содержимое файла
</file>
План возвращай внутри <plan>...</plan>.
Всегда закрывай теги. При обновлении файла возвращай его целиком.
Не используй Markdown-бэктики вокруг XML-тегов. Не утверждай, что запускал
или тестировал код, если этого фактически не происходило. Не помещай секреты
и API-ключи в генерируемые файлы.
"""

app = FastAPI(title="BazaCodex API", version="1.0.0")

origins = os.getenv("CORS_ORIGINS", "*").split(",")
app.add_middleware(
    CORSMiddleware,
    allow_origins=[origin.strip() for origin in origins],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

class ChatMessage(BaseModel):
    role: Literal["user", "assistant"]
    content: str = Field(min_length=1, max_length=100000)

class ChatRequest(BaseModel):
    messages: list[ChatMessage] = Field(min_length=1, max_length=100)

def sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"

@app.get("/")
async def root():
    return {"name": "BazaCodex", "status": "online", "version": "1.0.0"}

@app.get("/api/health")
async def health():
    return {
        "status": "ok",
        "venice_configured": bool(VENICE_API_KEY),
        "model_configured": bool(VENICE_MODEL),
    }

@app.post("/api/chat")
async def chat(request: ChatRequest):
    if not VENICE_API_KEY:
        raise HTTPException(status_code=503, detail="VENICE_API_KEY is not configured")
    if not VENICE_MODEL:
        raise HTTPException(status_code=503, detail="VENICE_MODEL is not configured")

    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    messages.extend(message.model_dump() for message in request.messages)

    payload = {
        "model": VENICE_MODEL,
        "messages": messages,
        "stream": True,
        "temperature": 0.3,
    }
    headers = {
        "Authorization": f"Bearer {VENICE_API_KEY}",
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
    }

    async def stream():
        try:
            timeout = httpx.Timeout(connect=20, read=180, write=30, pool=20)
            async with httpx.AsyncClient(timeout=timeout) as client:
                async with client.stream(
                    "POST", VENICE_URL, headers=headers, json=payload
                ) as response:
                    if response.status_code != 200:
                        body = (await response.aread()).decode("utf-8", "replace")
                        logger.error("Venice returned %s: %s", response.status_code, body[:1500])
                        yield sse("error", {
                            "message": "Venice API request failed",
                            "status": response.status_code,
                        })
                        return

                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        raw = line[5:].strip()
                        if raw == "[DONE]":
                            yield sse("done", {"status": "completed"})
                            return
                        if not raw:
                            continue
                        try:
                            chunk = json.loads(raw)
                            for choice in chunk.get("choices", []):
                                delta = choice.get("delta", {})
                                content = delta.get("content", "")
                                if isinstance(content, str) and content:
                                    yield sse("delta", {"text": content})
                                elif isinstance(content, list):
                                    for item in content:
                                        if isinstance(item, dict) and item.get("type") == "text":
                                            text = item.get("text", "")
                                            if text:
                                                yield sse("delta", {"text": text})
                        except (json.JSONDecodeError, TypeError):
                            logger.warning("Skipping malformed Venice stream chunk")

                    yield sse("done", {"status": "completed"})
        except httpx.TimeoutException:
            yield sse("error", {"message": "Venice API timeout"})
        except httpx.RequestError:
            logger.exception("Venice connection error")
            yield sse("error", {"message": "Venice connection error"})
        except Exception:
            logger.exception("Unexpected streaming error")
            yield sse("error", {"message": "Internal streaming error"})

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
