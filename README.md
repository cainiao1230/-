# Async Load Balancer

An async API gateway built with **FastAPI** for a multi-server decryption cluster. It features a priority queue backed by Redis Sorted Sets, key-affinity routing, hot-reload via Redis Pub/Sub, and per-server JWT token lifecycle management — all on a fully async stack with zero blocking I/O.

---

## Table of Contents

- [Architecture](#architecture)
- [Key Features](#key-features)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Design Decisions](#design-decisions)
- [Getting Started](#getting-started)
- [API Reference](#api-reference)
- [Redis Key Reference](#redis-key-reference)
- [Testing](#testing)
- [Known Limitations & Roadmap](#known-limitations--roadmap)
- [License](#license)

---

## Architecture

```
                         Client Request
                              │
                              ▼
                   ┌─────────────────────┐
                   │     FastAPI Router    │
                   │  Auth · Parse · Route │
                   └──────────┬──────────┘
                              │
                    ┌─────────┴─────────┐
                    │                   │
               Key Packet           Data Packet
                    │                   │
                    ▼                   ▼
          ┌─────────────────┐   ┌──────────────┐
          │ Redis Sorted Set │   │ Key Cache    │
          │ Priority Queue   │   │ Lookup (O(1))│
          └────────┬────────┘   └──────┬───────┘
                   │                    │
                   ▼                    │
          ┌─────────────────┐          │
          │  Worker Pool     │          │
          │  (ZPOPMIN + dispatch)       │
          └────────┬────────┘          │
                   │                    │
                   ▼                    ▼
          ┌─────────────────────────────────┐
          │       Decryption Server Cluster  │
          │          (A · B · C · ...)       │
          └─────────────────────────────────┘
```

### Dual Traffic Path

| Traffic Type | Pipeline | Latency |
|---|---|---|
| **Key Packet** | Auth → Parse → Load Balance → Priority Queue → Worker → Server | Queued (by priority) |
| **Data Packet** | Auth → Parse → Key Cache Lookup → Direct to Server | Zero queue delay |

Key packets are compute-heavy and require a server to derive the decryption key; they are dispatched through the priority queue. Data packets are lightweight and routed directly to the server that already holds the key — no queueing involved.

---

## Key Features

- **Fully Async** — FastAPI + httpx (HTTP/2) + aiomysql + redis.asyncio; zero blocking I/O across the entire stack.
- **Priority Queue** — Redis Sorted Set with composite scoring: `priority × 1e15 − timestamp × 1e6`. Lower score = higher priority. O(log N) insert and pop.
- **Key-Affinity Routing** — LRU key cache (OrderedDict, max 4096 entries) ensures data packets always reach the server that holds the corresponding key.
- **Hot Reload** — Redis Pub/Sub channel (`fastapi:reload`) triggers server list reload without restart; existing tokens and busy states are preserved via `db_id` mapping.
- **Per-Server Token Lifecycle** — Each backend server manages its own JWT token independently. 401 responses trigger automatic token refresh with retry, without affecting other servers.
- **Token Bucket Rate Limiter** — Configurable QPS limit with async-compatible locking.
- **Concurrency Control** — `asyncio.Semaphore` caps the number of in-flight requests to backend servers.
- **Graceful Fault Tolerance** — 401 auto-retry, database exception degradation, server busy timeout (36 s auto-recovery).
- **Automated Cleanup** — Scheduled daily tasks prune stale logs (2–30 day retention per table).

---

## Tech Stack

| Layer | Technology |
|---|---|
| Web Framework | FastAPI 0.103 |
| HTTP Client | httpx (HTTP/2, connection pool) |
| Database | MySQL + SQLAlchemy 2.0 (async) + aiomysql |
| Queue / Cache | Redis (Sorted Set, Pub/Sub, TTL strings) |
| Auth | JWT (HS256) + AES-256-CBC password encryption |
| Concurrency | asyncio.Semaphore + Token Bucket Limiter |
| Monitoring | Alibaba Cloud SMS alerts for server heartbeat |

---

## Project Structure

```
async-load-balancer/
├── app/
│   ├── routes/
│   │   ├── task_routes.py        # Request entry: auth, packet parsing, routing
│   │   └── user_routes.py        # User query endpoints
│   ├── load_balancer.py          # Core: round-robin, key cache, routing logic
│   ├── worker.py                 # Queue consumer: dispatch, retry, result handling
│   ├── task_service.py           # Priority queue scoring and enqueue logic
│   ├── packet_parser.py          # Binary packet parsing (key vs data packet)
│   ├── rate_limiter.py           # Token bucket rate limiter
│   ├── models.py                 # SQLAlchemy ORM models
│   ├── schemas.py                # Pydantic request/response schemas
│   ├── factory.py                # App factory: startup/shutdown lifecycle
│   ├── config.py                 # Environment variable configuration
│   ├── runtime.py                # Global runtime state (redis, httpx, semaphore)
│   ├── db.py                     # Async database engine & session
│   ├── key_cache.py              # Legacy key cache (compatibility layer)
│   ├── cleanup_utils.py          # Scheduled daily cleanup tasks
│   ├── monitor/
│   │   └── monitor.py            # Server heartbeat monitor + SMS alerts
│   └── sql/                      # DDL scripts (schema only, no seed data)
├── tests/
│   ├── conftest.py               # Pytest fixtures (mock B server, test Redis)
│   ├── test_rate_limit.py        # Token bucket unit tests
│   ├── test_priority_queue.py    # Priority queue sorting tests
│   └── test_queue_capacity.py    # Queue capacity & TTL boundary tests
├── main.py                       # Application entrypoint
└── requirements.txt
```

---

## Design Decisions

### 1. Composite Priority Score

```
score = priority × 1e15 − update_time.timestamp() × 1e6
```

- **Primary sort**: lower `priority` value → higher priority.
- **Secondary sort**: same priority → newer `update_time` wins.
- The `1e15` multiplier guarantees that priority differences always dominate timestamp differences.
- Both `ZADD` and `ZPOPMIN` are O(log N).

### 2. Two-Tier Token Cache

```
Client Request → In-Memory Dict (30 min TTL) → Redis (48 h TTL) → Database
```

- Hot tokens hit the in-memory cache with zero Redis round-trips.
- Redis TTL aligns with the JWT expiry window (48 hours).
- The shorter in-memory TTL (30 minutes) bounds the inconsistency window.

### 3. Key Dedup & Affinity

- `_key_cache`: LRU `OrderedDict` (max 4096 entries) stores successfully derived keys.
- `_processing_keys`: prevents the same key from being dispatched twice.
- Cache hit → always route to the same server (key affinity).
- When all servers are busy, the client waits up to 36 seconds with periodic cache checks.

### 4. Per-Server Token Lifecycle

Each backend server independently manages a 23-hour JWT token. On 401, the token is invalidated and refreshed in-place. Server failures are isolated — one server's token issue never cascades to others.

### 5. Database Transaction Separation

On successful key derivation (`keygen_succ`), three independent transactions are used:
1. Update user remaining request count.
2. Update `ServerStats` counters.
3. Insert decrypt log and server-key relation records.

This reduces lock contention and prevents partial rollback from affecting unrelated records.

---

## Getting Started

### Prerequisites

- Python 3.10+
- MySQL 5.7+
- Redis 6.0+

### 1. Clone & Install

```bash
git clone https://github.com/<your-username>/async-load-balancer.git
cd async-load-balancer
pip install -r requirements.txt
```

### 2. Initialize Database

Create the database and run the schema scripts in `app/sql/`:

```bash
mysql -u root -p -e "CREATE DATABASE \`decrypt-serve-admin\` CHARACTER SET utf8mb4;"
mysql -u root -p decrypt-serve-admin < app/sql/sys_user.sql
mysql -u root -p decrypt-serve-admin < app/sql/server_stats.sql
mysql -u root -p decrypt-serve-admin < app/sql/user_decrypt_log.sql
mysql -u root -p decrypt-serve-admin < app/sql/server_key_relation.sql
mysql -u root -p decrypt-serve-admin < app/sql/server_keygen_busy_log.sql
mysql -u root -p decrypt-serve-admin < app/sql/sys_menu.sql
```

### 3. Configure Environment Variables

Create a `.env` file (or export the variables):

```bash
# Database
MYSQL_DSN=mysql+aiomysql://root:password@127.0.0.1:3306/decrypt-serve-admin

# Redis (must point to a writable master)
REDIS_URL=redis://:password@127.0.0.1:6379/0

# Security
ADMIN_TOKEN=your-admin-secret
AES_KEY=your-aes-256-key-16b
AES_IV=your-aes-iv-16b
JWT_SECRET_KEY=your-jwt-secret

# Concurrency
B_MAX_CONCURRENCY=200
B_RATE_LIMIT=200
QUEUE_WAIT_TIMEOUT=60
MAX_QUEUE_SIZE=200

# Backend Servers (JSON array, or configure via database)
SERVERS_CONFIG='[{"url":"https://10.0.0.1","username":"admin","password":"pass"}]'

# SMS Alerts (optional)
SMS_ENABLED=false
SMS_ACCESS_KEY_ID=
SMS_ACCESS_KEY_SECRET=
SMS_SIGN_NAME=
SMS_TEMPLATE_CODE=
SMS_PHONE_NUMBERS=
```

### 4. Start the Server

```bash
uvicorn main:app --host 0.0.0.0 --port 5000
```

The startup log should show:
- Redis connection confirmed
- Server configs loaded from database
- Token pre-fetch results
- Worker pool started

---

## API Reference

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/login` | User login, returns JWT token |
| `GET` | `/api/yd/decryptl` | Decrypt endpoint (key or data packet) |
| `GET` | `/api/query/persondata` | Query user request quota |
| `GET` | `/api/server/stats` | Load balancer statistics (server status, cache sizes) |
| `GET` | `/` | Health check |

### Authentication

Two methods are supported:

**Method 1 — Username + Password** (simpler, one extra DB query):

```
GET /api/yd/decryptl?username=xxx&password=xxx&hex=...
```

**Method 2 — Token** (recommended, faster via in-memory cache):

```
GET /api/yd/decryptl?token=xxx&hex=...
```

### Decrypt Response Examples

**Key derived successfully:**
```json
{
  "msg": "keygen_succ",
  "sn": "1581F5KFD2311...",
  "hashcode": "a3b4c5d6"
}
```

**Server busy (key being processed):**
```json
{
  "msg": "keygen_busy",
  "note": "waiting 36s and try again."
}
```

**Data packet — no key found:**
```json
{
  "msg": "no_key"
}
```

---

## Redis Key Reference

| Key Pattern | Type | TTL | Purpose |
|---|---|---|---|
| `queue:priority` | Sorted Set | — | Priority task queue |
| `task:{task_id}` | String | 60s | Task state (queued / processing / completed / failed) |
| `user_token:{token}` | String | 48h | User session store |
| `fastapi:reload` | Pub/Sub | Ephemeral | Cross-process hot-reload signal |

---

## Testing

The project includes unit tests that run without external dependencies:

```bash
# Run all tests (requires a local Redis instance)
pytest tests/ -v

# Run only the rate limiter tests (no Redis needed)
pytest tests/test_rate_limit.py -v
```

| Test File | What It Covers |
|---|---|
| `test_rate_limit.py` | Token bucket correctness, refill, concurrent rate control |
| `test_priority_queue.py` | Priority sorting, same-priority tie-breaking, score calculation |
| `test_queue_capacity.py` | Queue full rejection, TTL expiration, concurrent enqueue, priority consistency under load |

---

## Known Limitations & Roadmap

- [ ] **Message Durability**: `ZPOPMIN` has no ACK mechanism. A worker crash loses the popped task. Consider migrating to Redis Streams with `XACK` or a processing queue pattern.
- [ ] **Empty-Queue Polling**: Current `ZPOPMIN` + `sleep(0.01)` spins on empty. Replace with `BZPOPMIN` for blocking pop.
- [ ] **Single-Process Cache**: `_key_cache` and `_processing_keys` are in-process dicts. Multi-process deployment requires migrating to Redis-backed storage.
- [ ] **Queue Overflow Handling**: Queue max is 200. Add explicit client-facing error messages when rejected.

---

## License

MIT
