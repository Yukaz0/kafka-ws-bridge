"""
app/websocket/manager.py
─────────────────────────────────────────────
WebSocket Connection Manager — Fan-out Pattern.

Mengelola semua koneksi WebSocket aktif dan mendistribusikan
pesan Kafka ke subscriber yang tepat berdasarkan topic.

Fitur:
- Per-topic subscription (client pilih topic yang ingin didengar)
- Thread-safe menggunakan asyncio.Lock
- Otomatis bersihkan koneksi mati
- Metrics: jumlah koneksi, jumlah pesan terbroadcast
"""
import asyncio
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Optional, Set
from uuid import UUID, uuid4

from fastapi import WebSocket
from starlette.websockets import WebSocketState

logger = logging.getLogger(__name__)


@dataclass
class WsConnection:
    """Representasi satu koneksi WebSocket."""
    id: UUID
    websocket: WebSocket
    subscribed_topics: Set[str] = field(default_factory=set)
    connected_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    messages_received: int = 0


class ConnectionManager:
    """
    Mengelola pool koneksi WebSocket dan melakukan fan-out pesan.

    Struktur internal:
    ┌──────────────────────────────────────────────┐
    │  _connections: dict[UUID, WsConnection]       │  ← semua koneksi aktif
    │  _topic_subs:  dict[topic, set[UUID]]         │  ← indeks per topic
    └──────────────────────────────────────────────┘
    """

    def __init__(self):
        self._connections: Dict[UUID, WsConnection] = {}
        self._topic_subs: Dict[str, Set[UUID]] = defaultdict(set)
        self._lock = asyncio.Lock()
        self._total_broadcast = 0

    # ── Lifecycle ──────────────────────────────────────────────────────────

    async def connect(self, websocket: WebSocket) -> WsConnection:
        """Terima dan registrasi koneksi WebSocket baru."""
        await websocket.accept()
        conn = WsConnection(id=uuid4(), websocket=websocket)
        async with self._lock:
            self._connections[conn.id] = conn
        logger.info("WebSocket connected", extra={"conn_id": str(conn.id)})
        return conn

    async def disconnect(self, conn: WsConnection) -> None:
        """Hapus koneksi dan semua subscriptionnya."""
        async with self._lock:
            # Hapus dari semua topic subscriptions
            for topic in list(conn.subscribed_topics):
                self._topic_subs[topic].discard(conn.id)
                if not self._topic_subs[topic]:
                    del self._topic_subs[topic]
            # Hapus dari registry utama
            self._connections.pop(conn.id, None)

        logger.info(
            "WebSocket disconnected",
            extra={
                "conn_id": str(conn.id),
                "topics_was": list(conn.subscribed_topics),
                "messages_received": conn.messages_received,
            },
        )

    # ── Subscription ───────────────────────────────────────────────────────

    async def subscribe(self, conn: WsConnection, topic: str) -> None:
        """Daftarkan koneksi ke topic tertentu."""
        async with self._lock:
            conn.subscribed_topics.add(topic)
            self._topic_subs[topic].add(conn.id)
        logger.debug(
            "Client subscribed",
            extra={"conn_id": str(conn.id), "topic": topic},
        )

    async def unsubscribe(self, conn: WsConnection, topic: str) -> None:
        """Lepas subscription koneksi dari topic."""
        async with self._lock:
            conn.subscribed_topics.discard(topic)
            self._topic_subs[topic].discard(conn.id)
            if not self._topic_subs[topic]:
                self._topic_subs.pop(topic, None)

    # ── Broadcasting ────────────────────────────────────────────────────────

    async def broadcast_to_topic(self, topic: str, data: bytes) -> int:
        """
        Kirim data (bytes) ke semua subscriber sebuah topic.
        
        Menggunakan asyncio.gather untuk kirim paralel.
        Koneksi yang mati otomatis dibersihkan.
        
        Returns:
            Jumlah subscriber yang berhasil menerima pesan.
        """
        # Snapshot subscriber IDs (tidak perlu lock saat broadcast)
        subscriber_ids = set(self._topic_subs.get(topic, set()))
        if not subscriber_ids:
            return 0

        # Kumpulkan koneksi yang valid
        connections = [
            self._connections[cid]
            for cid in subscriber_ids
            if cid in self._connections
        ]
        if not connections:
            return 0

        # Kirim paralel ke semua subscriber
        tasks = [
            self._safe_send(conn, data)
            for conn in connections
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        # Bersihkan koneksi yang mati
        dead_conns = [
            conn
            for conn, result in zip(connections, results)
            if isinstance(result, Exception)
        ]
        for conn in dead_conns:
            await self.disconnect(conn)

        success_count = sum(1 for r in results if not isinstance(r, Exception))
        self._total_broadcast += success_count
        return success_count

    async def broadcast_text_to_topic(self, topic: str, text: str) -> int:
        """Kirim text ke semua subscriber sebuah topic."""
        return await self.broadcast_to_topic(topic, text.encode("utf-8"))

    async def send_to_connection(self, conn: WsConnection, data: bytes) -> bool:
        """Kirim pesan ke satu koneksi spesifik."""
        try:
            await self._safe_send(conn, data)
            return True
        except Exception:
            await self.disconnect(conn)
            return False

    # ── Internals ───────────────────────────────────────────────────────────

    async def _safe_send(self, conn: WsConnection, data: bytes) -> None:
        """
        Kirim bytes ke WebSocket dengan pengecekan state.
        Raise exception jika koneksi sudah mati.
        """
        if conn.websocket.client_state != WebSocketState.CONNECTED:
            raise ConnectionError(f"WebSocket {conn.id} tidak connected")
        await conn.websocket.send_bytes(data)
        conn.messages_received += 1

    # ── Stats ────────────────────────────────────────────────────────────────

    @property
    def total_connections(self) -> int:
        return len(self._connections)

    @property
    def total_broadcast(self) -> int:
        return self._total_broadcast

    def subscriptions_by_topic(self) -> Dict[str, int]:
        """Jumlah subscriber per topic."""
        return {
            topic: len(ids)
            for topic, ids in self._topic_subs.items()
        }

    def get_connection_info(self) -> list[dict]:
        """Info semua koneksi aktif (untuk debugging/admin)."""
        return [
            {
                "id": str(c.id),
                "topics": list(c.subscribed_topics),
                "connected_at": c.connected_at.isoformat(),
                "messages_received": c.messages_received,
            }
            for c in self._connections.values()
        ]
