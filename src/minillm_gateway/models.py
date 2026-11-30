import json
from typing import Literal

from pydantic import BaseModel, Field


class ChatMessage(BaseModel):
    role: Literal["system", "developer", "user", "assistant", "tool"]
    content: str


class ChatCompletionRequest(BaseModel):
    model: str = Field(min_length=1)
    messages: list[ChatMessage] = Field(min_length=1)
    stream: bool = False
    temperature: float | None = Field(default=None, ge=0, le=2)
    max_tokens: int | None = Field(default=None, ge=1)

    @property
    def cacheable(self) -> bool:
        return not self.stream and self.temperature in (None, 0)


class Choice(BaseModel):
    index: int = 0
    message: ChatMessage
    finish_reason: str = "stop"


class ChatCompletionResponse(BaseModel):
    id: str
    object: Literal["chat.completion"] = "chat.completion"
    created: int
    model: str
    choices: list[Choice]


def sse_chunk(identifier: str, model: str, created: int, token: str | None) -> bytes:
    choice = {
        "index": 0,
        "delta": {"content": token} if token is not None else {},
        "finish_reason": "stop" if token is None else None,
    }
    data = {
        "id": identifier,
        "model": model,
        "created": created,
        "object": "chat.completion.chunk",
        "choices": [choice],
    }
    return ("data: " + json.dumps(data, ensure_ascii=False) + "\n\n").encode()


class TokenDetector:
    """Inspect fragmented SSE data lines only until the first content delta."""

    def __init__(self):
        self.pending = bytearray()

    def feed(self, chunk: bytes) -> bool:
        self.pending.extend(chunk)
        start = 0
        while (end := self.pending.find(b"\n", start)) >= 0:
            line = self.pending[start:end].rstrip(b"\r")
            start = end + 1
            if line.startswith(b"data:"):
                try:
                    choices = json.loads(line[5:])["choices"]
                    if any(
                        choice.get("delta", {}).get("content") for choice in choices
                    ):
                        return True
                except (ValueError, TypeError, KeyError, AttributeError):
                    pass
        del self.pending[:start]
        return False
