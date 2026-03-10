"""
app/kafka/consumer.py
─────────────────────────────────────────────
Confluent Kafka Consumer — Async wrapper menggunakan ThreadPoolExecutor.

Confluent Kafka Python client bersifat synchronous (librdkafka),
sehingga kita jalankan di thread terpisah dan bridge ke asyncio
menggunakan run_in_executor + asyncio.Queue untuk backpressure.

Pattern ini memungkinkan:
- Throughput tinggi dari librdkafka (C library)
- Non-blocking di asyncio event loop
- Backpressure control via bounded Queue
"""
import asyncio
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, List, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException, Message

from app.core.config import Settings

logger = logging.getLogger(__name__)


class KafkaConsumerBridge:
    """
    Jembatan antara Confluent Kafka (synchronous) dan asyncio.

    Arsitektur:
    ┌─────────────────────────────────────────────────────────┐
    │  Thread Pool (blocking)     │   asyncio event loop      │
    │                             │                           │
    │  librdkafka poll() ─────────►  asyncio.Queue  ─────────►  WS broadcast
    │  (C library, high throughput)  (bounded, backpressure)  │
    └─────────────────────────────────────────────────────────┘
    """

    def __init__(self, settings: Settings):
        self._settings = settings
        self._consumer: Optional[Consumer] = None
        self._queue: asyncio.Queue = asyncio.Queue(
            maxsize=settings.queue_max_size
        )
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._connected = False

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def queue(self) -> asyncio.Queue:
        return self._queue

    def _poll_loop(
        self,
        topics: List[str],
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        """
        Thread blocking: poll Kafka dan masukkan pesan ke asyncio.Queue.
        Berjalan di thread terpisah agar tidak memblokir event loop.
        """
        cfg = self._settings.confluent_consumer_config
        self._consumer = Consumer(cfg)

        try:
            self._consumer.subscribe(topics)
            self._connected = True
            logger.info(
                "Kafka consumer subscribed",
                extra={"topics": topics, "group": cfg["group.id"]},
            )

            batch_size = self._settings.consumer_batch_size
            poll_timeout = self._settings.consumer_poll_timeout

            while self._running:
                # Consume dalam batch untuk efisiensi
                messages = self._consumer.consume(
                    num_messages=batch_size,
                    timeout=poll_timeout,
                )

                for msg in messages:
                    if msg is None:
                        continue

                    # Handle error
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            # End of partition — normal, bukan error
                            continue
                        logger.error(
                            "Kafka consumer error",
                            extra={"error": str(msg.error())},
                        )
                        continue

                    # Bridge: masukkan message ke asyncio queue (thread-safe)
                    # put_nowait agar tidak blocking jika queue penuh → skip (backpressure)
                    try:
                        loop.call_soon_threadsafe(
                            self._queue.put_nowait,
                            msg,
                        )
                    except asyncio.QueueFull:
                        logger.warning(
                            "Queue penuh, pesan di-drop (backpressure aktif)",
                            extra={"topic": msg.topic(), "offset": msg.offset()},
                        )

        except KafkaException as e:
            logger.error("Kafka exception di consumer loop", exc_info=e)
            self._connected = False
        finally:
            if self._consumer:
                self._consumer.close()
                self._consumer = None
                self._connected = False
                logger.info("Kafka consumer ditutup")

    async def start(self, topics: List[str]) -> None:
        """Jalankan consumer loop di background thread."""
        if self._running:
            return

        self._running = True
        self._loop = asyncio.get_event_loop()

        self._thread = threading.Thread(
            target=self._poll_loop,
            args=(topics, self._loop),
            daemon=True,
            name="kafka-consumer-thread",
        )
        self._thread.start()
        logger.info("Kafka consumer thread dimulai")

    async def stop(self) -> None:
        """Hentikan consumer loop dengan graceful shutdown."""
        self._running = False
        self._connected = False

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=10)
            logger.info("Kafka consumer thread berhenti")

    async def get_message(self) -> Optional[Message]:
        """Ambil satu pesan dari queue (non-blocking dengan timeout kecil)."""
        try:
            return await asyncio.wait_for(self._queue.get(), timeout=1.0)
        except asyncio.TimeoutError:
            return None
