# Distributed URL Shortener

A backend-only URL shortening system implementing distributed ID generation, multi-instance load balancing, Redis caching, distributed request coalescing, PostgreSQL streaming replication, and hash-based database sharding.

The system was developed incrementally, with performance benchmarks and failure-injection tests conducted at different architectural stages to evaluate scalability, reliability, and engineering trade-offs.

## Key Results

| Metric | Result |
|---|---|
| Dataset migrated | 1,396,639 URL records |
| Backend instances | 4 |
| Primary database shards | 3 |
| Read replicas | 1 |
| Redundant database read reduction | 74.03% |
| Read replica throughput improvement | 39.75% at concurrency 100 |
| Sharding throughput improvement | 12.43% at concurrency 100 |
| Maximum shard load deviation | 0.163% |
| Combined sharding benchmark requests | 180,000 |
| Sharding benchmark success rate | 100% |

All performance measurements were obtained in a local, single-machine environment.

## Technology Stack

| Layer | Technology |
|---|---|
| Backend | Node.js, Express.js |
| Primary storage | PostgreSQL 18 |
| Distributed cache | Redis |
| Load balancer | Nginx |
| ID generation | Snowflake-style IDs, Base62 |
| Database partitioning | FNV-1a hashing |
| Replication | PostgreSQL physical streaming replication |
| Benchmarking | Custom Node.js concurrent workload scripts |
| Environment | Ubuntu 24.04 |

## System Architecture

```mermaid
flowchart TD
    C[Clients] --> LB[Nginx Load Balancer :8080]

    LB --> B1[Backend :3001]
    LB --> B2[Backend :3002]
    LB --> B3[Backend :3003]
    LB --> B4[Backend :3004]

    B1 --> S[URL Service Layer]
    B2 --> S
    B3 --> S
    B4 --> S

    S --> R[Redis Cache and Distributed Locks]
    S --> SF[Snowflake ID Generator]
    S --> H[FNV-1a Shard Router]

    SF --> R
    SF --> D0

    H --> D0[Shard 0 :5432]
    H --> D1[Shard 1 :5434]
    H --> D2[Shard 2 :5435]

    D0 -. WAL Streaming .-> RR[Read Replica :5433]
    H -. Shard 0 Replica-First Reads .-> RR
```

## Features

- URL shortening and HTTP redirection
- Optional URL expiration
- Snowflake-style distributed short-code generation
- Base62 encoding
- Redis cache-aside architecture
- Expiration-aware cache TTL
- Process-local request coalescing
- Redis-based distributed request coalescing
- Distributed worker ID allocation using renewable leases
- Durable timestamp reservations
- Multi-instance backend load balancing
- PostgreSQL streaming replication
- Replica-first reads with automatic primary fallback
- Deterministic hash-based database sharding
- Shard-level failure isolation
- Graceful application shutdown
- Request-level performance instrumentation
- Configurable architecture through environment flags

## Core Design

### 1. Distributed ID Generation

The system uses a Snowflake-style 64-bit identifier consisting of:

| Component | Bits |
|---|---:|
| Reserved sign bit | 1 |
| Timestamp | 41 |
| Worker ID | 10 |
| Sequence number | 12 |

This supports up to 1,024 worker IDs and 4,096 sequence values per millisecond per worker.

Generated identifiers are encoded using Base62 and prefixed with `sf_`.

Redis leases coordinate worker ID allocation across backend instances. Token-based lease renewal and release prevent an outdated worker from modifying another worker's lease.

PostgreSQL stores durable timestamp reservations to prevent overlapping timestamp windows when worker IDs are reused.

The generator handles sequence exhaustion and rejects backward clock movement.

### 2. Redis Cache

The redirect path follows a cache-aside strategy:

1. Receive a short-code redirect request.
2. Check Redis for the corresponding URL.
3. Return the cached URL if available and unexpired.
4. On a cache miss, query the appropriate database.
5. Populate Redis with the result.
6. Return an HTTP 302 redirect.

Cache keys follow the format:

```text
url:<shortCode>
```

The default cache TTL is five minutes, bounded by the remaining URL lifetime.

Redis failures are handled through database fallback for redirect requests.

### 3. Distributed Request Coalescing

Concurrent requests for the same uncached URL can create redundant database queries.

The system implements two levels of request coalescing:

**Process-local coalescing**

An in-memory Promise map allows concurrent requests within the same backend process to share an outstanding database operation.

**Distributed coalescing**

Redis locks coordinate cache population across multiple backend instances.

The lock mechanism uses:

- Atomic SET NX PX operations
- Unique ownership tokens
- Token-validated Lua lock release
- Bounded waiting with jitter
- Cache rechecking
- Database fallback

This reduces redundant database reads during concurrent cold-cache workloads.

### 4. Horizontal Backend Scaling

Four independent Express.js backend instances run behind an Nginx reverse proxy.

Nginx provides round-robin request distribution and passive upstream failure handling.

Backend instances share Redis and PostgreSQL infrastructure while maintaining independent application processes and Snowflake worker IDs.

### 5. PostgreSQL Read Replication

Shard 0 uses a physical PostgreSQL streaming replica.

The replica receives WAL changes asynchronously from its primary.

Read routing follows:

- Query the replica first for Shard 0 redirects.
- Fall back to the primary if the replica is unavailable.
- Fall back to the primary if the requested record is missing from the replica.
- Route all writes to primary databases.

This handles temporary replica unavailability and missing records caused by replication lag.

### 6. Database Sharding

The URL dataset is horizontally partitioned across three PostgreSQL primary instances.

Shard selection is calculated using:

```javascript
shardIndex = hashShortCode(shortCode) % 3;
```

The system uses FNV-1a hashing to distribute short codes deterministically.

Both creation and redirect operations use the same routing algorithm.

Each shard maintains an independent URL table and connection pool. Snowflake coordination state remains centralized on Shard 0.

| Database | Port | Responsibility |
|---|---:|---|
| Shard 0 | 5432 | URL storage and Snowflake coordination |
| Read replica | 5433 | Shard 0 read operations |
| Shard 1 | 5434 | URL storage |
| Shard 2 | 5435 | URL storage |

### 7. Data Migration

An existing dataset of 1,396,639 URL records was migrated from a single database into three shards.

Migration was performed using batched copying, deterministic routing, full-record verification, source cleanup, and sequence synchronization.

| Shard | Records after migration | Distribution |
|---|---:|---:|
| Shard 0 | 465,637 | 33.3398% |
| Shard 1 | 465,844 | 33.3546% |
| Shard 2 | 465,158 | 33.3055% |
| Total | 1,396,639 | 100% |

A total of 931,002 records were transferred to the additional shards.

All original records were verified, with no detected record loss or placement mismatches.

## API Documentation

### Create a Short URL

```http
POST /urls
Content-Type: application/json
```

Request:

```json
{
  "originalUrl": "https://example.com",
  "expiresAt": "2028-01-01T00:00:00Z"
}
```

The expiration timestamp is optional.

Example response:

```json
{
  "id": "123",
  "shortCode": "sf_9g1zP7kIbY",
  "originalUrl": "https://example.com",
  "shortUrl": "http://localhost:8080/r/sf_9g1zP7kIbY",
  "createdAt": "2026-12-28T10:00:00.000Z",
  "expiresAt": "2028-01-01T00:00:00.000Z"
}
```

Status: `201 Created`

### Redirect

```http
GET /r/:shortCode
```

Returns an HTTP 302 redirect to the original URL.

### Health Check

```http
GET /health
```

Returns application health and backend instance information.

### HTTP Status Codes

| Status | Description |
|---|---|
| 200 | Health check successful |
| 201 | URL created |
| 302 | Redirect successful |
| 400 | Invalid request |
| 404 | Short code not found |
| 410 | URL expired |
| 500 | Internal creation error |
| 503 | Redirect service temporarily unavailable |

## Performance Benchmarks

### Experimental Environment

- Ubuntu 24.04
- 12 logical CPU cores
- Approximately 16 GB RAM
- Four Node.js backend processes
- Local PostgreSQL and Redis instances
- Nginx reverse proxy
- Custom concurrent HTTP benchmark client

All components share the same physical hardware.

### 1. Cache Performance

A warm-cache benchmark involving 2,000 redirect requests achieved:

| Metric | Result |
|---|---:|
| Cache hit rate | 100% |
| Database reads | 0 |
| Average HTTP latency | 25.56 ms |
| P95 HTTP latency | 40.73 ms |
| Throughput | 1,924.80 requests/sec |

Caching eliminated database reads during the measured workload, although it did not improve end-to-end throughput relative to the instrumented database-only baseline.

### 2. Snowflake ID Generation

An isolated benchmark compared random short-code generation with Snowflake-style ID generation.

| Strategy | Median IDs/sec |
|---|---:|
| Random generation | 186,764.96 |
| Snowflake generation | 516,730.90 |

Snowflake generation achieved approximately 2.77x higher isolated generation throughput.

This benchmark predates durable timestamp reservation integration. The full URL creation API benchmark did not show a corresponding throughput improvement.

### 3. Distributed Request Coalescing

Benchmark configuration:

- Four backend instances
- 20 cold-cache request bursts
- 100 concurrent requests per burst
- 2,000 total requests per configuration

| Metric | Local coalescing | Distributed coalescing |
|---|---:|---:|
| Database reads | 77 | 20 |
| Average latency | 15.87 ms | 20.98 ms |
| P95 latency | 31.11 ms | 46.22 ms |

Distributed coalescing reduced redundant database reads by 74.03%, at the cost of additional coordination latency.

### 4. Read Replication

The replication benchmark used a mixed workload of 90% redirects and 10% URL creation requests.

| Concurrency | Primary-only RPS | Replica-enabled RPS |
|---:|---:|---:|
| 50 | 1,188.78 | 1,336.10 |
| 100 | 1,257.37 | 1,757.11 |
| 200 | 1,484.43 | 1,419.26 |

At concurrency 100:

- Throughput improved by 39.75%.
- Average read latency decreased by 28.65%.
- P95 read latency decreased by 32.14%.
- All 81,000 measured redirect reads in the replica-enabled configuration were served by the replica.

The replica-enabled configuration had additional database connection capacity. Performance declined at concurrency 200.

### 5. Database Sharding

Benchmark configuration:

- Four backend instances
- 90% redirect requests
- 10% creation requests
- Cache disabled
- Replica routing disabled
- 10,000 measured requests per run
- Three runs per concurrency level
- 90,000 measured requests per configuration
- 180,000 measured requests in total

#### Throughput

| Concurrency | Unsharded RPS | Sharded RPS | Change |
|---:|---:|---:|---:|
| 50 | 1,242.83 | 1,375.20 | +10.65% |
| 100 | 1,668.24 | 1,875.62 | +12.43% |
| 200 | 1,844.51 | 1,657.76 | -10.12% |

#### Latency at Concurrency 100

| Metric | Unsharded | Sharded |
|---|---:|---:|
| Average latency | 59.74 ms | 53.13 ms |
| Overall P95 | 93.29 ms | 82.67 ms |
| Read P95 | 92.64 ms | 81.95 ms |
| Write P95 | 100.27 ms | 87.26 ms |

#### Request Distribution

| Shard | Reads | Writes | Total |
|---|---:|---:|---:|
| Shard 0 | 26,966 | 2,993 | 29,959 |
| Shard 1 | 26,991 | 3,001 | 29,992 |
| Shard 2 | 27,043 | 3,006 | 30,049 |

Maximum deviation from ideal uniform request distribution: 0.163%.

All 180,000 measured requests succeeded, with zero duplicate short codes detected within individual benchmark runs.

### 6. Horizontal Scaling Observations

Horizontal application scaling was evaluated using one, two, and four backend instances while controlling total primary database pool capacity.

At concurrency 100:

| Backend instances | Redirect RPS | Creation RPS |
|---:|---:|---:|
| 1 | 3,665.75 | 1,808.35 |
| 2 | 3,170.35 | 1,509.95 |
| 4 | 2,027.85 | 1,367.94 |

Increasing the number of application processes did not improve throughput on the shared local hardware.

The experiment recorded 539,999 successful requests out of 540,000 measured requests. One request returned HTTP 502. The two-instance creation result at concurrency 100 was based on two valid runs using the lower throughput result.

The exact causes of the performance degradation and isolated failure were not established through profiling.

## Reliability and Failure Testing

| Failure scenario | Observed behavior |
|---|---|
| Primary database unavailable with warm cache | Cached redirects remain available |
| Database unavailable with cold cache | Redirect request fails gracefully |
| Read replica unavailable | Reads fall back to the primary |
| Replication lag causing missing records | Primary fallback |
| Abandoned distributed lock | Recovery after lock expiration |
| Stale lock owner | Token-based release prevents deletion of another owner's lock |
| Worker process restart | Durable timestamp reservation protects against overlapping windows |
| Worker lease expiration | Invalid worker lease prevents further ID generation when detected |
| One non-coordination shard unavailable | Other healthy shards remain accessible |
| Expired URL | HTTP 410 |
| Nonexistent URL | HTTP 404 |

The final integrated smoke test validated URL creation, short-code uniqueness within the test batch, shard placement, redirect correctness, cache behavior, replica routing, expiration handling, and backend health.

## Performance Instrumentation

The application exposes request-level metrics through HTTP response headers, including:

- Backend instance ID
- Shard ID
- Database query duration
- Redis query duration
- Cache status
- Database read count
- Primary and replica read attempts
- Database source
- Replica fallback reason

These metrics are used by the benchmark scripts to validate routing behavior and measure performance.

## Project Structure

Key directories and files:

```text
.
├── benchmarks/
├── scripts/
├── src/
│   ├── config/
│   │   ├── db.js
│   │   └── redis.js
│   ├── controllers/
│   │   └── urlController.js
│   ├── routes/
│   ├── services/
│   │   ├── urlService.js
│   │   ├── cacheService.js
│   │   ├── databaseReadService.js
│   │   ├── distributedLockService.js
│   │   ├── workerIdService.js
│   │   └── timestampReservationService.js
│   ├── utils/
│   │   ├── snowflake.js
│   │   ├── base62.js
│   │   └── shardRouter.js
│   ├── app.js
│   └── server.js
├── .env.example
├── .gitignore
├── package.json
└── README.md
```

## Local Setup

### Prerequisites

- Node.js with native Fetch API support
- npm
- PostgreSQL
- Redis
- Nginx for multi-instance load balancing

### Installation

```bash
git clone https://github.com/poojithabhanu2705/url-ds-.git
cd url-ds-
npm install
cp .env.example .env
```

Update `.env` with local database and Redis connection details.

### Database Schema

Create the `url_shortener` database and initialize the URL table:

```sql
CREATE TABLE urls (
    id BIGSERIAL PRIMARY KEY,
    short_code VARCHAR(20) UNIQUE NOT NULL,
    original_url TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP
);
```

Initialize durable Snowflake coordination state on the authoritative primary:

```sql
CREATE TABLE snowflake_worker_state (
    worker_id INTEGER PRIMARY KEY
        CHECK (worker_id BETWEEN 0 AND 1023),
    reserved_until BIGINT NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);
```

For a minimal single-database setup, disable sharding and replica routing in `.env`.

### Start the Application

```bash
npm start
```

### Multi-Instance Setup

After provisioning PostgreSQL shards, the streaming replica, Redis, and Nginx, start four backend processes in separate terminals:

```bash
PORT=3001 INSTANCE_ID=backend-1 PUBLIC_BASE_URL=http://localhost:8080 npm start
```

```bash
PORT=3002 INSTANCE_ID=backend-2 PUBLIC_BASE_URL=http://localhost:8080 npm start
```

```bash
PORT=3003 INSTANCE_ID=backend-3 PUBLIC_BASE_URL=http://localhost:8080 npm start
```

```bash
PORT=3004 INSTANCE_ID=backend-4 PUBLIC_BASE_URL=http://localhost:8080 npm start
```

The full distributed configuration requires additional infrastructure provisioning and database migration.

Do not enable or disable sharding against an existing populated database without migrating the dataset appropriately.

## Testing and Benchmarking

The repository includes custom scripts for testing distributed ID generation, worker coordination, shard routing, data migration, failure isolation, and performance.

Example commands:

```bash
node scripts/shard-distribution-check.js
```

```bash
node scripts/shard-connection-check.js
```

```bash
node scripts/sharding-e2e-check.js
```

```bash
node benchmarks/sharding-benchmark.js sharded
```

```bash
node benchmarks/sharding-benchmark.js unsharded
```

The benchmark scripts require their corresponding infrastructure configuration, environment flags, and seeded datasets.

The unsharded benchmark requires a separate restored URL database and must not overwrite authoritative Snowflake reservation state.

Some failure and migration scripts intentionally modify database contents or stop local database instances. They should only be executed against dedicated development environments.

## Engineering Trade-offs and Limitations

- All infrastructure runs on one physical machine. The experiments do not establish production-scale horizontal scalability.
- Additional backend processes and database instances introduce resource contention.
- Sharding improves performance at moderate concurrency but reduces throughput at concurrency 200 in the measured environment.
- Sharding benchmarks use equal URL pool capacity, but the unsharded configuration has additional Snowflake coordination connections.
- Different physical database layouts and cache states may influence benchmark results.
- Modulo-based sharding requires data redistribution when changing the shard count.
- Snowflake coordination depends on Redis and the authoritative PostgreSQL primary.
- Worker lease handling has remaining watchdog and shutdown edge cases.
- Distributed locks are not renewed during long-running database operations.
- Distributed coalescing is best-effort rather than an exactly-once guarantee.
- Only Shard 0 has a read replica.
- Automatic replica promotion and primary failover are not implemented.
- Local BIGSERIAL IDs are not globally unique across shards; public short codes are the distributed identifiers.
- Data migration is performed offline.
- Asynchronous analytics and custom aliases are not implemented.
- The system is a backend engineering project rather than a production-hosted service.
