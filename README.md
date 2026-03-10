# kafka-ws-bridge 🚀

A lightweight Python microservice that bridges **Apache Kafka** to **WebSocket** clients in real-time.

Built with **FastAPI** + **Confluent Kafka** — designed to handle millions of messages per second.

---

## How It Works

```
Kafka Topic → [kafka-ws-bridge] → WebSocket Clients
```

1. The service subscribes to one or more Kafka topics
2. Every incoming message is instantly broadcast to all connected WebSocket clients subscribed to that topic
3. Clients can also publish messages back to Kafka via HTTP

---

## Features

- ⚡ **High-throughput** — internal async queue with batch polling
- 📡 **Topic-based routing** — clients subscribe to specific topics
- 🔁 **Kafka Producer** — publish messages to Kafka via REST API
- 📊 **Health & Metrics** — built-in `/health` and `/metrics` endpoints
- 🐳 **Docker ready** — includes `Dockerfile` and `docker-compose.yml`
- ☁️ **Confluent Cloud support** — SASL/SSL authentication built-in

---

## Quick Start

### 1. Clone & Setup

```bash
git clone https://github.com/Yukaz0/kafka-ws-bridge.git
cd kafka-ws-bridge
cp .env.example .env
```

### 2. Edit `.env`

```env
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPICS=sensor-data,alerts
APP_PORT=8000
```

### 3. Run with Docker

```bash
docker-compose up -d
```

Or run locally:

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

---

## Connecting via WebSocket

Connect to a topic using the WebSocket URL:

```
ws://localhost:8000/ws/{topic}
```

**Example (JavaScript):**

```js
const ws = new WebSocket("ws://localhost:8000/ws/sensor-data");

ws.onmessage = (event) => {
  const data = JSON.parse(event.data);
  console.log(data);
};
```

**Message format received:**

```json
{
  "event": "kafka.message",
  "topic": "sensor-data",
  "partition": 0,
  "offset": 42,
  "key": "device-001",
  "payload": { "temp": 36.5 },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

---

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/health` | Health check |
| `GET` | `/topics` | List active Kafka topics |
| `GET` | `/metrics/connections` | Active WebSocket connections |
| `POST` | `/publish/{topic}` | Publish a message to Kafka |
| `WS` | `/ws/{topic}` | Connect as WebSocket subscriber |

**Publish example:**

```bash
curl -X POST http://localhost:8000/publish/sensor-data \
  -H "Content-Type: application/json" \
  -d '{"temp": 36.5, "device": "sensor-001"}'
```

---

## Configuration

All config via environment variables (see `.env.example`):

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPICS` | `sensor-data,alerts` | Topics to subscribe (comma-separated) |
| `KAFKA_GROUP_ID` | `ws-bridge-group` | Consumer group ID |
| `APP_PORT` | `8000` | Server port |
| `QUEUE_MAX_SIZE` | `50000` | Internal queue buffer size |
| `CONSUMER_BATCH_SIZE` | `500` | Messages per poll |

For **Confluent Cloud**, add:

```env
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=your-api-key
KAFKA_SASL_PASSWORD=your-api-secret
```

---

## Tech Stack

- [FastAPI](https://fastapi.tiangolo.com/) — async web framework
- [confluent-kafka](https://github.com/confluentinc/confluent-kafka-python) — Kafka client
- [structlog](https://www.structlog.org/) — structured logging
- [orjson](https://github.com/ijl/orjson) — fast JSON serialization
- [Prometheus](https://prometheus.io/) — metrics (optional)

---

## License

MIT
