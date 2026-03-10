"""
tests/test_ws_manager.py
─────────────────────────────────────────────
Unit tests untuk WebSocket ConnectionManager.
"""
import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from app.websocket.manager import ConnectionManager, WsConnection
from starlette.websockets import WebSocketState


# ── Fixtures ─────────────────────────────────
def make_mock_ws(connected: bool = True) -> MagicMock:
    """Buat mock WebSocket."""
    ws = MagicMock()
    ws.accept = AsyncMock()
    ws.send_bytes = AsyncMock()
    ws.client_state = WebSocketState.CONNECTED if connected else WebSocketState.DISCONNECTED
    return ws


# ── Tests ────────────────────────────────────
class TestConnectionManager:

    @pytest.mark.asyncio
    async def test_connect_adds_connection(self):
        manager = ConnectionManager()
        ws = make_mock_ws()
        conn = await manager.connect(ws)
        
        assert conn.id is not None
        assert manager.total_connections == 1
        ws.accept.assert_called_once()

    @pytest.mark.asyncio
    async def test_subscribe_and_unsubscribe(self):
        manager = ConnectionManager()
        ws = make_mock_ws()
        conn = await manager.connect(ws)

        await manager.subscribe(conn, "sensor-data")
        assert "sensor-data" in conn.subscribed_topics
        assert manager.subscriptions_by_topic()["sensor-data"] == 1

        await manager.unsubscribe(conn, "sensor-data")
        assert "sensor-data" not in conn.subscribed_topics
        assert "sensor-data" not in manager.subscriptions_by_topic()

    @pytest.mark.asyncio
    async def test_broadcast_to_topic(self):
        manager = ConnectionManager()
        ws1 = make_mock_ws()
        ws2 = make_mock_ws()

        conn1 = await manager.connect(ws1)
        conn2 = await manager.connect(ws2)

        await manager.subscribe(conn1, "alerts")
        await manager.subscribe(conn2, "alerts")

        count = await manager.broadcast_to_topic("alerts", b'{"event":"test"}')
        assert count == 2
        ws1.send_bytes.assert_called_once()
        ws2.send_bytes.assert_called_once()

    @pytest.mark.asyncio
    async def test_broadcast_skips_no_subscribers(self):
        manager = ConnectionManager()
        count = await manager.broadcast_to_topic("empty-topic", b"data")
        assert count == 0

    @pytest.mark.asyncio
    async def test_disconnect_cleans_subscriptions(self):
        manager = ConnectionManager()
        ws = make_mock_ws()
        conn = await manager.connect(ws)
        await manager.subscribe(conn, "topic-a")
        await manager.subscribe(conn, "topic-b")

        await manager.disconnect(conn)

        assert manager.total_connections == 0
        assert "topic-a" not in manager.subscriptions_by_topic()
        assert "topic-b" not in manager.subscriptions_by_topic()

    @pytest.mark.asyncio
    async def test_dead_connection_auto_removed_on_broadcast(self):
        manager = ConnectionManager()
        ws_live = make_mock_ws(connected=True)
        ws_dead = make_mock_ws(connected=False)
        ws_dead.send_bytes = AsyncMock(side_effect=Exception("broken pipe"))

        conn_live = await manager.connect(ws_live)
        conn_dead = await manager.connect(ws_dead)

        await manager.subscribe(conn_live, "test")
        await manager.subscribe(conn_dead, "test")

        assert manager.total_connections == 2

        count = await manager.broadcast_to_topic("test", b"data")
        # Hanya 1 yang berhasil, 1 mati dan dihapus
        assert count == 1
        assert manager.total_connections == 1
