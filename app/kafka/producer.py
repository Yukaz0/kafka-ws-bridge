"""
app/kafka/producer.py
─────────────────────────────────────────────
Confluent Kafka Producer — Async wrapper.

Menggunakan pattern yang sama dengan consumer: 
jalankan di ThreadPool agar non-blocking.
"""
import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Optional

from confluent_kafka import Producer

from app.core.config import Settings
from app.core.serializer import safe_encode

logger = logging.getLogger(__name__)


class KafkaProducerBridge:
    """
    Async-friendly wrapper untuk Confluent Kafka Producer.
    Produksi pesan secara non-blocking menggunakan ThreadPoolExecutor.
    """

    def __init__(self, settings: Settings):
        self._settings = settings
        self._producer: Optional[Producer] = None
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="kafka-producer")
        self._connected = False

    @property
    def is_connected(self) -> bool:
        return self._connected

    async def start(self) -> None:
        """Inisialisasi producer Confluent Kafka."""
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            self._executor,
            self._init_producer,
        )

    def _init_producer(self) -> None:
        cfg = self._settings.confluent_producer_config
        self._producer = Producer(cfg)
        self._connected = True
        logger.info(
            "Kafka producer initialized",
            extra={"bootstrap.servers": cfg["bootstrap.servers"]},
        )

    async def produce(
        self,
        topic: str,
        value: object,
        key: Optional[str] = None,
        headers: Optional[dict] = None,
    ) -> None:
        """
        Kirim pesan ke Kafka topic secara async.
        
        Args:
            topic: Nama Kafka topic
            value: Data yang akan dikirim (dict/list/str/bytes)
            key: Optional message key untuk partitioning
            headers: Optional Kafka headers
        """
        if not self._producer:
            raise RuntimeError("Producer belum diinisialisasi. Panggil start() terlebih dahulu.")

        # Serialize value
        raw_value = value if isinstance(value, bytes) else safe_encode(value)
        raw_key = key.encode("utf-8") if key else None

        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            self._executor,
            self._produce_sync,
            topic,
            raw_value,
            raw_key,
            headers,
        )

    def _produce_sync(
        self,
        topic: str,
        value: bytes,
        key: Optional[bytes],
        headers: Optional[dict],
    ) -> None:
        """Synchronous produce + delivery callback."""
        def delivery_report(err, msg):
            if err:
                logger.error(
                    "Pesan gagal terkirim",
                    extra={"topic": topic, "error": str(err)},
                )
            else:
                logger.debug(
                    "Pesan terkirim",
                    extra={
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                    },
                )

        self._producer.produce(
            topic=topic,
            value=value,
            key=key,
            headers=headers or {},
            on_delivery=delivery_report,
        )
        # Poll untuk trigger delivery callback
        self._producer.poll(0)

    async def flush(self, timeout: float = 5.0) -> None:
        """Flush semua pesan yang masih di-buffer."""
        if self._producer:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(
                self._executor,
                lambda: self._producer.flush(timeout),
            )

    async def stop(self) -> None:
        """Flush dan tutup producer."""
        if self._producer:
            await self.flush()
            self._connected = False
            self._producer = None
            logger.info("Kafka producer ditutup")
        self._executor.shutdown(wait=False)
