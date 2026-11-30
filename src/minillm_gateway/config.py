"""Validated configuration shared by the server and benchmark."""

import os
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, model_validator


class Settings(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class UpstreamConfig(Settings):
    name: str = Field(default="mock", min_length=1)
    base_url: HttpUrl = HttpUrl("http://127.0.0.1:8001")
    priority: int = 0
    weight: float = Field(default=1, gt=0)


class RateLimitConfig(Settings):
    capacity: int = Field(default=100, ge=1)
    refill_rate: float = Field(default=100, gt=0)


class CircuitBreakerConfig(Settings):
    failure_threshold: int = Field(default=3, ge=1)
    recovery_timeout: float = Field(default=5, gt=0)
    half_open_max_calls: int = Field(default=1, ge=1)


class CacheConfig(Settings):
    capacity: int = Field(default=256, ge=1)
    ttl: float = Field(default=60, gt=0)


class GatewayConfig(Settings):
    upstreams: list[UpstreamConfig] = Field(
        default_factory=lambda: [UpstreamConfig()], min_length=1
    )
    rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    circuit_breaker: CircuitBreakerConfig = Field(default_factory=CircuitBreakerConfig)
    cache: CacheConfig = Field(default_factory=CacheConfig)
    max_connections: int = Field(default=100, ge=1)
    max_keepalive_connections: int = Field(default=20, ge=0)
    timeout: float = Field(default=30, gt=0)
    connect_timeout: float = Field(default=3, gt=0)
    metrics_window: int = Field(default=2048, ge=1)

    @model_validator(mode="after")
    def unique_names(self) -> Self:
        if len({up.name for up in self.upstreams}) != len(self.upstreams):
            raise ValueError("upstream names must be unique")
        return self

    @classmethod
    def load(cls, data: dict | None = None) -> Self:
        if data is not None:
            return cls.model_validate(data)
        return cls.model_validate_json(os.environ.get("MINILLM_CONFIG", "{}"))
