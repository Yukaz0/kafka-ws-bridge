"""
app/main.py
─────────────────────────────────────────────
FastAPI application entry point.

Lifecycle:
1. startup  → inisialisasi KafkaConsumer + KafkaProducer
2. running  → background task: drain queue & broadcast ke WS
3. shutdown → graceful shutdown consumer & producer
"""
import asyncio
import logging
import logging.config
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncGenerator

import structlog
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.core.config import get_settings
from app.core.serializer import encode, decode
from app.kafka.consumer import KafkaConsumerBridge
from app.kafka.producer import KafkaProducerBridge
from app.models.message import HealthResponse, WsEnvelope
from app.websocket.manager import ConnectionManager
from app.websocket import routes as ws_routes

# ─────────────────────────────────────────────
# Logging setup (structlog + stdlib)
# ─────────────────────────────────────────────
structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
        structlog.processors.StackInfoRenderer(),
        structlog.dev.ConsoleRenderer(),
    ],
    wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    logger_factory=structlog.PrintLoggerFactory(),
)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

settings = get_settings()

# ─────────────────────────────────────────────
# Singleton instances (dibuat saat startup)
# ─────────────────────────────────────────────
consumer_bridge = KafkaConsumerBridge(settings)
producer_bridge = KafkaProducerBridge(settings)
connection_manager = ConnectionManager()


# ─────────────────────────────────────────────
# Background task: drain Kafka queue → WS broadcast
# ─────────────────────────────────────────────
async def kafka_to_ws_dispatcher() -> None:
    """
    Loop utama yang menghubungkan Kafka consumer dengan WebSocket manager.
    
    Mengambil pesan dari queue (yang diisi thread consumer)
    lalu broadcast ke semua WebSocket subscriber topic tersebut.
    """
    logger.info("Dispatcher Kafka→WS dimulai")
    queue = consumer_bridge.queue

    while True:
        try:
            # Tunggu pesan dari queue
            msg = await asyncio.wait_for(queue.get(), timeout=1.0)

            topic = msg.topic()

            # Parse value
            raw_value = msg.value()
            try:
                payload = decode(raw_value)
            except Exception:
                payload = raw_value.decode("utf-8", errors="replace") if raw_value else None

            # Bungkus dalam WsEnvelope standard
            envelope = encode({
                "event": "kafka.message",
                "topic": topic,
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key().decode("utf-8") if msg.key() else None,
                "payload": payload,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            })

            # Fan-out ke semua WS subscriber topic ini
            count = await connection_manager.broadcast_to_topic(topic, envelope)

            if count > 0:
                logger.debug(
                    "Pesan di-broadcast",
                    extra={
                        "topic": topic,
                        "offset": msg.offset(),
                        "subscribers": count,
                    },
                )

        except asyncio.TimeoutError:
            # Tidak ada pesan — cek apakah consumer masih hidup
            continue
        except Exception as e:
            logger.error("Error di dispatcher", exc_info=e)
            await asyncio.sleep(0.1)


# ─────────────────────────────────────────────
# App Lifespan (startup & shutdown)
# ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    """Kelola lifecycle: startup → running → shutdown."""
    logger.info("=== kafka-ws-bridge starting up ===")
    logger.info(f"Topics: {settings.topics_list}")
    logger.info(f"Kafka: {settings.kafka_bootstrap_servers}")

    # Inject manager ke router
    ws_routes.set_manager(connection_manager)

    # Start Kafka producer
    await producer_bridge.start()
    logger.info("Kafka producer ready")

    # Start Kafka consumer
    await consumer_bridge.start(topics=settings.topics_list)
    logger.info("Kafka consumer started")

    # Start dispatcher background task
    dispatcher_task = asyncio.create_task(
        kafka_to_ws_dispatcher(),
        name="kafka-ws-dispatcher",
    )

    logger.info("=== kafka-ws-bridge ready ===")

    yield  # ← aplikasi berjalan

    # ── Graceful Shutdown ──
    logger.info("=== kafka-ws-bridge shutting down ===")

    dispatcher_task.cancel()
    try:
        await dispatcher_task
    except asyncio.CancelledError:
        pass

    await consumer_bridge.stop()
    await producer_bridge.stop()
    logger.info("=== kafka-ws-bridge stopped ===")


# ─────────────────────────────────────────────
# FastAPI App
# ─────────────────────────────────────────────
app = FastAPI(
    title=settings.app_title,
    version=settings.app_version,
    description="High-throughput Kafka → WebSocket bridge (Confluent Kafka + FastAPI)",
    lifespan=lifespan,
)

# CORS — sesuaikan dengan kebutuhan production
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # Ganti dengan domain spesifik di production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include WebSocket routes
app.include_router(ws_routes.router, tags=["WebSocket"])


# ─────────────────────────────────────────────
# HTTP Endpoints (REST)
# ─────────────────────────────────────────────
@app.get("/health", response_model=HealthResponse, tags=["Monitoring"])
async def health_check():
    """Health check endpoint — untuk load balancer dan Docker healthcheck."""
    return HealthResponse(
        status="ok",
        version=settings.app_version,
        kafka_connected=consumer_bridge.is_connected,
        active_connections=connection_manager.total_connections,
        subscriptions=connection_manager.subscriptions_by_topic(),
    )


@app.get("/metrics/connections", tags=["Monitoring"])
async def connections_info():
    """Detail semua koneksi WebSocket aktif (untuk debugging)."""
    return {
        "total_connections": connection_manager.total_connections,
        "total_broadcast": connection_manager.total_broadcast,
        "subscriptions": connection_manager.subscriptions_by_topic(),
        "connections": connection_manager.get_connection_info(),
    }


@app.post("/publish/{topic}", tags=["Kafka Producer"])
async def publish_message(topic: str, request: Request):
    """
    Publish pesan ke Kafka topic via HTTP POST.
    Berguna untuk testing atau trigger event dari service lain.
    
    Body: JSON apapun
    """
    try:
        body = await request.json()
        await producer_bridge.produce(topic=topic, value=body)
        return {"status": "ok", "topic": topic, "published": True}
    except Exception as e:
        return JSONResponse(
            status_code=500,
            content={"status": "error", "message": str(e)},
        )


@app.get("/topics", tags=["Info"])
async def list_topics():
    """Daftar topic yang sedang di-consume."""
    return {
        "topics": settings.topics_list,
        "kafka_bootstrap_servers": settings.kafka_bootstrap_servers,
        "group_id": settings.kafka_group_id,
    }
