# MatchMaking Service (Test Task)

## Overview

This project implements a **distributed matchmaking system** for grouping players into matches.
The solution is designed to be **scalable**, **race-condition safe**, and **easy to run locally** using Docker.

The system consists of:
- **MatchMaking.Service** — HTTP API + match state storage
- **MatchMaking.Worker** — background workers that form matches
- **Redis** — shared state & atomic queue operations
- **Kafka** — asynchronous communication between Service and Workers

---

## Architecture

### High-level flow

1. Client sends `POST /matchmaking/search`
2. Service:
   - applies rate limiting (max 1 request per 100 ms)
   - enqueues the user in Redis
   - publishes a message to Kafka (`matchmaking.request`)
3. One of the Workers:
   - atomically pops `N` users from Redis
   - creates a match
   - publishes `matchmaking.complete` event
4. Service consumes `matchmaking.complete`:
   - stores match result in Redis
5. Client polls `GET /matchmaking/match` to retrieve match info

```
Client
  ↓
MatchMaking.Service
  ↓ (Kafka: matchmaking.request)
MatchMaking.Worker (x2)
  ↓ (Kafka: matchmaking.complete)
MatchMaking.Service
  ↓
Client
```

---

## Projects

```
MatchMaking/
├─ MatchMaking.slnx
├─ docker-compose.yml
├─ MatchMaking.Service/
├─ MatchMaking.Worker/
└─ MatchMaking.Contracts/
```

### MatchMaking.Service
- Minimal API
- Endpoints:
  - `POST /matchmaking/search`
  - `GET  /matchmaking/match`
- Kafka producer + consumer
- Redis-backed state store

### MatchMaking.Worker
- Background service
- Kafka consumer (`matchmaking.request`)
- Kafka producer (`matchmaking.complete`)
- Uses Redis Lua scripts for atomic operations

### MatchMaking.Contracts
- Shared DTOs
- `IMatchmakingStateStore` interface

---

## Key Design Decisions

- **Redis Lua scripts** guarantee atomic enqueue/pop operations
- **Kafka** decouples request intake from match formation
- **Multiple workers** can run safely in parallel
- **Polling-based API** simplifies client interaction
- **Docker Compose** provides a one-command local setup

---

## API

### POST `/matchmaking/search`

Enqueue user for matchmaking.

**Query parameters**
- `userId` — unique user identifier

**Rules**
- Max 1 successful request per 100 ms per user
- Returns immediately (no blocking)

**Responses**
- `204 No Content` — request accepted
- `400 Bad Request` — invalid input or rate limit exceeded

**Example**
```bash
curl -X POST "http://localhost:8080/matchmaking/search?userId=user1"
```

---

### GET `/matchmaking/match`

Retrieve match information for the user.

**Query parameters**
- `userId` — unique user identifier

**Responses**
- `200 OK` — match found (JSON)
- `404 Not Found` — match not ready yet

**Example**
```bash
curl "http://localhost:8080/matchmaking/match?userId=user1"
```

---

## Configuration

All configuration is done via `appsettings.json` and environment variables.

Defaults for Docker Compose:
- Redis: `redis:6379`
- Kafka: `kafka:9092`

---

## Running the Project

### Prerequisites
- Docker
- Docker Compose

---

### Start everything

From the repository root:

```bash
docker compose up --build
```

This will start:
- Redis
- Kafka
- MatchMaking.Service
- 2 instances of MatchMaking.Worker

---

### Verify containers

```bash
docker compose ps
```

---

### End-to-end test

```bash
curl -X POST "http://localhost:8080/matchmaking/search?userId=u1"
curl -X POST "http://localhost:8080/matchmaking/search?userId=u2"
curl -X POST "http://localhost:8080/matchmaking/search?userId=u3"

curl "http://localhost:8080/matchmaking/match?userId=u1"
```

---

## Notes

- Match results are stored with TTL in Redis
- Workers are stateless and horizontally scalable
- Redis and Kafka containers use local Docker volumes

---

## Possible Improvements

- Authentication & authorization
- WebSocket-based notifications instead of polling
- Metrics and health checks
- Persistent storage for match history
