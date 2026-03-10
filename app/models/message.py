"""
app/models/message.py
─────────────────────────────────────────────
Pydantic schemas untuk validasi pesan Kafka dan WebSocket.
"""
from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


class KafkaMessage(BaseModel):
    """Representasi pesan yang diterima dari Kafka."""
    topic: str
    partition: int
    offset: int
    key: Optional[str] = None
    value: Any
    timestamp: datetime
    headers: dict[str, str] = Field(default_factory=dict)


class WsEnvelope(BaseModel):
    """
    Amplop standar yang dikirim ke WebSocket client.
    Semua pesan dari server menggunakan format ini.
    """
    event: str                          # Nama event, e.g. "kafka.message"
    topic: str                          # Kafka topic asal
    payload: Any                        # Data utama (JSON-serializable)
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )

    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }


class WsClientCommand(BaseModel):
    """
    Perintah yang dikirim dari WebSocket client ke server.
    Client bisa subscribe/unsubscribe topic tertentu.
    """
    action: str                         # "subscribe" | "unsubscribe" | "ping"
    topic: Optional[str] = None         # Topic yang dituju

    @field_validator("action")
    @classmethod
    def validate_action(cls, v: str) -> str:
        allowed = {"subscribe", "unsubscribe", "ping"}
        if v not in allowed:
            raise ValueError(f"action harus salah satu dari: {allowed}")
        return v


class HealthResponse(BaseModel):
    """Response untuk endpoint /health."""
    status: str = "ok"
    version: str
    kafka_connected: bool
    active_connections: int
    subscriptions: dict[str, int]      # topic -> jumlah subscriber
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
