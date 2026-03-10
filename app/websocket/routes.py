"""
app/websocket/routes.py
─────────────────────────────────────────────
WebSocket endpoint definitions.

Client flow:
1. Connect ke /ws/{topic}    → auto-subscribe ke topic tersebut
   ATAU
   Connect ke /ws            → manual subscribe via command JSON

2. Server kirim pesan Kafka sebagai bytes (JSON encoded)

3. Client bisa kirim command:
   {"action": "subscribe",   "topic": "sensor-data"}
   {"action": "unsubscribe", "topic": "sensor-data"}
   {"action": "ping"}
"""
import logging

import orjson
from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.core.serializer import decode, encode
from app.models.message import WsClientCommand, WsEnvelope
from app.websocket.manager import ConnectionManager, WsConnection

logger = logging.getLogger(__name__)

router = APIRouter()

# Manager di-inject dari main.py via dependency
# Gunakan pattern module-level singleton yang di-set saat startup
_manager: ConnectionManager | None = None


def set_manager(manager: ConnectionManager) -> None:
    global _manager
    _manager = manager


def get_manager() -> ConnectionManager:
    if _manager is None:
        raise RuntimeError("ConnectionManager belum diinisialisasi")
    return _manager


# ─────────────────────────────────────────────
# Endpoint 1: Subscribe ke satu topic langsung via URL
# ─────────────────────────────────────────────
@router.websocket("/ws/{topic}")
async def ws_topic_endpoint(websocket: WebSocket, topic: str):
    """
    WebSocket endpoint untuk subscribe ke topic spesifik.
    
    URL: ws://host:8000/ws/sensor-data
    
    Server akan mengirim semua pesan dari topic tersebut
    dalam format JSON bytes.
    """
    manager = get_manager()
    conn: WsConnection = await manager.connect(websocket)
    await manager.subscribe(conn, topic)

    # Kirim konfirmasi ke client
    welcome = encode({
        "event": "connected",
        "conn_id": str(conn.id),
        "subscribed_topic": topic,
        "message": f"Berhasil subscribe ke topic: {topic}",
    })
    await websocket.send_bytes(welcome)

    try:
        # Keep-alive loop — tunggu command dari client atau disconnect
        while True:
            raw = await websocket.receive_bytes()
            await _handle_client_command(conn, raw, manager)

    except WebSocketDisconnect:
        await manager.disconnect(conn)

    except Exception as e:
        logger.error("Error di ws_topic_endpoint", exc_info=e)
        await manager.disconnect(conn)


# ─────────────────────────────────────────────
# Endpoint 2: Multi-topic subscription via commands
# ─────────────────────────────────────────────
@router.websocket("/ws")
async def ws_multiplex_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint untuk subscribe ke banyak topic dinamis.
    
    URL: ws://host:8000/ws
    
    Client mengirim command JSON untuk subscribe/unsubscribe:
    {"action": "subscribe",   "topic": "sensor-data"}
    {"action": "unsubscribe", "topic": "alerts"}
    {"action": "ping"}
    """
    manager = get_manager()
    conn: WsConnection = await manager.connect(websocket)

    # Kirim konfirmasi koneksi
    welcome = encode({
        "event": "connected",
        "conn_id": str(conn.id),
        "message": "Terhubung. Kirim command untuk subscribe ke topic.",
        "example_command": {"action": "subscribe", "topic": "sensor-data"},
    })
    await websocket.send_bytes(welcome)

    try:
        while True:
            raw = await websocket.receive_bytes()
            await _handle_client_command(conn, raw, manager)

    except WebSocketDisconnect:
        await manager.disconnect(conn)

    except Exception as e:
        logger.error("Error di ws_multiplex_endpoint", exc_info=e)
        await manager.disconnect(conn)


# ─────────────────────────────────────────────
# Helper: proses command dari client
# ─────────────────────────────────────────────
async def _handle_client_command(
    conn: WsConnection,
    raw: bytes,
    manager: ConnectionManager,
) -> None:
    """Parse dan proses command JSON dari WebSocket client."""
    try:
        data = decode(raw)
        if not isinstance(data, dict):
            return

        cmd = WsClientCommand(**data)

        if cmd.action == "ping":
            await conn.websocket.send_bytes(encode({"event": "pong"}))

        elif cmd.action == "subscribe" and cmd.topic:
            await manager.subscribe(conn, cmd.topic)
            await conn.websocket.send_bytes(encode({
                "event": "subscribed",
                "topic": cmd.topic,
                "current_subscriptions": list(conn.subscribed_topics),
            }))

        elif cmd.action == "unsubscribe" and cmd.topic:
            await manager.unsubscribe(conn, cmd.topic)
            await conn.websocket.send_bytes(encode({
                "event": "unsubscribed",
                "topic": cmd.topic,
                "current_subscriptions": list(conn.subscribed_topics),
            }))

    except Exception as e:
        logger.debug("Invalid client command", extra={"error": str(e)})
        try:
            await conn.websocket.send_bytes(encode({
                "event": "error",
                "message": f"Command tidak valid: {str(e)}",
            }))
        except Exception:
            pass
