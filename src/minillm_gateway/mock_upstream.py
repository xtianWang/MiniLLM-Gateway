import asyncio
import os
import random
import time
import uuid

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import Field, ValidationError

from .config import Settings
from .models import (
    ChatCompletionRequest,
    ChatCompletionResponse,
    ChatMessage,
    Choice,
    sse_chunk,
)


class MockConfig(Settings):
    base_latency: float = Field(default=0.01, ge=0)
    jitter: float = Field(default=0.005, ge=0)
    token_delay: float = Field(default=0.005, ge=0)
    fail_rate: float = Field(default=0, ge=0, le=1)
    status_code: int = Field(default=503, ge=400, le=599)
    timeout_rate: float = Field(default=0, ge=0, le=1)
    timeout_delay: float = Field(default=35, ge=0)


def create_mock_app(config: MockConfig | None = None) -> FastAPI:
    settings = config or MockConfig.model_validate_json(
        os.environ.get("MINILLM_MOCK_CONFIG", "{}")
    )
    app = FastAPI(title="MiniLLM Mock")

    requests = 0

    @app.get("/metrics")
    async def metrics():
        return {"chat_requests": requests}

    @app.post("/v1/chat/completions")
    async def completions(payload: ChatCompletionRequest, request: Request):
        nonlocal requests
        requests += 1
        overrides = {}
        for name in ("fail_rate", "status_code", "timeout_rate"):
            value = request.query_params.get(name)
            if value is None:
                value = request.headers.get("x-mock-" + name.replace("_", "-"))
            if value is not None:
                overrides[name] = value
        try:
            cfg = MockConfig.model_validate(settings.model_dump() | overrides)
        except ValidationError as error:
            raise HTTPException(422, str(error)) from error
        delay = cfg.base_latency + random.uniform(0, cfg.jitter)
        if random.random() < cfg.timeout_rate:
            delay += cfg.timeout_delay
        await asyncio.sleep(delay)
        if random.random() < cfg.fail_rate:
            raise HTTPException(cfg.status_code, "Injected mock failure")

        identifier = "chatcmpl-" + uuid.uuid4().hex
        created = int(time.time())
        words = ("Mock reply: " + payload.messages[-1].content).split()[
            : payload.max_tokens
        ]
        if payload.stream:

            async def events():
                for index, word in enumerate(words):
                    await asyncio.sleep(cfg.token_delay)
                    token = (" " if index else "") + word
                    yield sse_chunk(identifier, payload.model, created, token)
                yield sse_chunk(identifier, payload.model, created, None)
                yield b"data: [DONE]\n\n"

            return StreamingResponse(events(), media_type="text/event-stream")
        choice = Choice(message=ChatMessage(role="assistant", content=" ".join(words)))
        return ChatCompletionResponse(
            id=identifier, model=payload.model, created=created, choices=[choice]
        )

    return app


def main():
    uvicorn.run(create_mock_app(), host="127.0.0.1", port=8001)


if __name__ == "__main__":
    main()
