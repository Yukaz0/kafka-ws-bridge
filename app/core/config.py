"""
app/core/config.py
─────────────────────────────────────────────
Konfigurasi terpusat menggunakan pydantic-settings.
Semua nilai dibaca dari environment variables / .env file.
"""
from functools import lru_cache
from typing import List

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ── App ──────────────────────────────────────────
    app_title: str = "kafka-ws-bridge"
    app_version: str = "1.0.0"
    app_host: str = "0.0.0.0"
    app_port: int = 8000
    app_workers: int = 4
    app_log_level: str = "info"

    # ── Kafka (Confluent) ────────────────────────────
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_group_id: str = "ws-bridge-group"
    kafka_auto_offset_reset: str = "latest"
    kafka_security_protocol: str = "PLAINTEXT"

    # Confluent Cloud SASL (opsional)
    kafka_sasl_mechanism: str = "PLAIN"
    kafka_sasl_username: str = ""
    kafka_sasl_password: str = ""

    # Topics yang akan di-consume (koma-separated)
    kafka_topics: str = "sensor-data,alerts,events"

    # ── Performance ──────────────────────────────────
    queue_max_size: int = 50_000
    consumer_batch_size: int = 500
    consumer_poll_timeout: float = 0.1

    # ── Monitoring ───────────────────────────────────
    enable_metrics: bool = True
    metrics_port: int = 9090

    # ── Computed properties ──────────────────────────
    @property
    def topics_list(self) -> List[str]:
        """Mengembalikan daftar topik Kafka sebagai list."""
        return [t.strip() for t in self.kafka_topics.split(",") if t.strip()]

    @property
    def confluent_consumer_config(self) -> dict:
        """
        Confluent Kafka consumer config dict.
        Dioptimasi untuk throughput tinggi.
        """
        cfg = {
            "bootstrap.servers": self.kafka_bootstrap_servers,
            "group.id": self.kafka_group_id,
            "auto.offset.reset": self.kafka_auto_offset_reset,
            "security.protocol": self.kafka_security_protocol,
            # Performa
            "fetch.min.bytes": 1,
            "fetch.max.bytes": 52_428_800,       # 50 MB
            "max.partition.fetch.bytes": 10_485_760,  # 10 MB per partition
            "queued.max.messages.kbytes": 102_400,    # 100 MB internal queue
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 1000,
            "session.timeout.ms": 30_000,
            "heartbeat.interval.ms": 10_000,
            "max.poll.interval.ms": 300_000,
        }
        # Tambahkan SASL config jika pakai Confluent Cloud
        if self.kafka_sasl_username:
            cfg.update({
                "sasl.mechanism": self.kafka_sasl_mechanism,
                "sasl.username": self.kafka_sasl_username,
                "sasl.password": self.kafka_sasl_password,
            })
        return cfg

    @property
    def confluent_producer_config(self) -> dict:
        """
        Confluent Kafka producer config dict.
        Dioptimasi untuk throughput tinggi.
        """
        cfg = {
            "bootstrap.servers": self.kafka_bootstrap_servers,
            "security.protocol": self.kafka_security_protocol,
            # Performa
            "compression.type": "lz4",           # Kompresi cepat
            "linger.ms": 5,                       # Batching kecil
            "batch.size": 1_048_576,              # 1 MB per batch
            "queue.buffering.max.messages": 100_000,
            "queue.buffering.max.kbytes": 102_400,   # 100 MB
            "acks": "1",                          # Leader ack (speed vs durability)
            "retries": 3,
            "retry.backoff.ms": 100,
        }
        if self.kafka_sasl_username:
            cfg.update({
                "sasl.mechanism": self.kafka_sasl_mechanism,
                "sasl.username": self.kafka_sasl_username,
                "sasl.password": self.kafka_sasl_password,
            })
        return cfg


@lru_cache()
def get_settings() -> Settings:
    """Singleton settings — dipanggil sekali, di-cache selamanya."""
    return Settings()
