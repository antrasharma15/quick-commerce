# Hyperlocal Quick-Commerce & Real-Time Delivery Engine

![Node.js](https://img.shields.io/badge/Node.js-Express.js-339933?style=flat-square&logo=nodedotjs&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7--Alpine-DC382D?style=flat-square&logo=redis&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-3--Management-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15--Alpine-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)
![JavaScript](https://img.shields.io/badge/Language-JavaScript-F7DF1E?style=flat-square&logo=javascript&logoColor=black)

A **System Design Engineering Project** focused on designing and implementing the backend architecture of a hyperlocal, 10-minute grocery delivery platform inspired by Blinkit and Zepto.

> **This project demonstrates how system design principles can be translated into a working backend architecture, addressing real-world challenges of scalability, concurrency, asynchronous processing, data consistency and fault tolerance in a hyperlocal quick-commerce platform.**

---

## Table of Contents

- [System Design Overview](#system-design-overview)
- [System Design Challenges and Architectural Solutions](#system-design-challenges-and-architectural-solutions)
- [System Architecture](#system-architecture)
- [Why This Architecture?](#why-this-architecture)
- [Implementation Details](#implementation-details)
- [Project Workflow](#project-workflow)
- [Repository and Setup](#repository-and-setup)
- [Testing as System Design Validation](#testing-as-system-design-validation)
- [Current Status and Roadmap](#current-status-and-roadmap)
- [Learning Outcomes](#learning-outcomes)

---

## System Design Overview

The primary objective of this project is not simply to build a grocery ordering application. It is to understand and implement how a real-world, high-concurrency, distributed backend system is architected to handle simultaneous requests, inventory consistency, asynchronous processing, service failures, and reliable order delivery.

In a 10-minute quick-commerce platform, every architectural principle directly protects either **latency**, **correctness**, or **availability**:

- **Distributed system architecture:** Separating the API layer, cache, message broker, database, and background workers allows each component to scale and fail independently instead of creating a single bottleneck.
- **Event-driven architecture:** Order placement emits an event (`order.created`) rather than executing every downstream step inline, decoupling order intake from inventory deduction and fulfillment.
- **Asynchronous communication:** Decoupling HTTP request handling from heavy database writes keeps API response times fast during flash sales or peak evening grocery rushes.
- **Caching strategies:** Storefront catalog browsing is overwhelmingly read-heavy; caching per-store product catalogs prevents repeated database scans from saturating PostgreSQL.
- **Database transactions and data consistency:** Order confirmation and stock deduction must succeed or fail together (`BEGIN` / `COMMIT` / `ROLLBACK`) so a customer is never charged or confirmed for unreserved stock.
- **Race-condition prevention and inventory concurrency:** When multiple customers order the last unit of an item simultaneously, conditional atomic updates (`stock >= quantity`) prevent overselling without application-level locking bugs.
- **Message acknowledgement and delivery guarantees:** Manual consumer acknowledgements (`noAck: false`) and RabbitMQ publisher confirmations ensure messages are never silently lost if a worker crashes mid-flight.
- **Fault tolerance and failure recovery:** Transient infrastructure blips (such as temporary PostgreSQL unavailability or deadlocks) should trigger controlled recovery rather than dropping customer orders.
- **Retry mechanisms and dead-letter queues:** Bounded, delayed retries handle temporary outages without tight retry loops, while dead-letter queues isolate permanently invalid orders for inspection.
- **Separation of responsibilities through independent workers:** Running `inventoryWorker.js` as a separate process isolates CPU/DB-heavy order processing from the Express API event loop.
- **Containerisation and infrastructure orchestration:** Running Redis, RabbitMQ, and PostgreSQL in Docker Compose guarantees reproducible ports, healthchecks, and persistence across developer environments.

---

## System Design Challenges and Architectural Solutions

| Engineering challenge | Architectural solution | Technology |
| :--- | :--- | :--- |
| High product-read latency | Cache-aside strategy | Redis |
| Concurrent order processing | Atomic conditional stock updates and transactions | PostgreSQL |
| API blocking during order processing | Asynchronous message processing | RabbitMQ |
| Duplicate message delivery | Idempotency and unique order IDs | PostgreSQL |
| Temporary service failures | TTL-based retry mechanism | RabbitMQ |
| Permanently failed messages | Dead Letter Exchange and DLQ | RabbitMQ |
| Infrastructure consistency | Container orchestration | Docker Compose |

### Practical Quick-Commerce Scenarios

1. **High product-read latency:** Thousands of users in the same neighborhood open the app at 7:00 PM to browse dairy and snacks at their nearest dark store (`store101`). Serving every catalog read from PostgreSQL would overwhelm disk I/O and connection pools. A Redis cache-aside layer (`products:<storeId>`, 5-minute TTL) serves repeat reads from memory.
2. **Concurrent order processing:** Two customers simultaneously tap "Order" for the last carton of milk in `store101`. An application-level read-then-write check would allow both to pass. Executing an atomic conditional `UPDATE` inside a PostgreSQL transaction ensures only one transaction decrements `stock` while the second receives `rowCount === 0`.
3. **API blocking during order processing:** If the checkout endpoint waited synchronously for inventory checks, order insertion, and downstream dispatch, a spike in traffic would exhaust HTTP worker threads and cause client timeouts. Publishing to RabbitMQ lets the API return `202 Accepted` immediately.
4. **Duplicate message delivery:** Network retries or consumer restarts can deliver the same `orderId` more than once. Checking whether `order_id` already exists in `orders` inside the transaction makes order processing idempotent and prevents double-deducting inventory.
5. **Temporary service failures:** If PostgreSQL restarts or hits a transient connection error (`ECONNREFUSED`, `ETIMEDOUT`, `57P01`, `40001`, `40P01`), immediately rejecting the order would lose a valid sale. Routing the message to a 60-second TTL retry queue gives the database time to recover before re-attempting.
6. **Permanently failed messages:** An order referencing a non-existent product, insufficient stock, or malformed payload will never succeed on retry. Routing permanent failures directly to a Dead Letter Exchange (`orders_dlx`) and `order_dlq` prevents poison messages from blocking `order_queue`.
7. **Infrastructure consistency:** Differences in local Redis, RabbitMQ, or PostgreSQL versions cause subtle bugs across machines. Docker Compose pins `redis:7-alpine`, `rabbitmq:3-management`, and `postgres:15-alpine` with uniform ports and healthchecks.

---

## System Architecture

The diagram below shows the **currently implemented** backend pipeline alongside **planned** future components.

```mermaid
flowchart LR
    Client(["Customer / Client"])

    subgraph Implemented["Implemented Backend Architecture"]
        direction TB
        API["Express API<br/>(api/server.js :3001)"]
        Redis[("Redis 7<br/>Cache-Aside<br/>products:&lt;storeId&gt;")]
        PG[("PostgreSQL 15<br/>products &amp; orders")]

        subgraph RMQ["RabbitMQ 3"]
            Ex["orders_exchange<br/>(topic, durable)"]
            OQ["order_queue<br/>(durable)"]
            RetryEx["orders_retry_exchange<br/>(direct, durable)"]
            RetryQ["order_retry_queue<br/>(60s TTL, durable)"]
            DLX["orders_dlx<br/>(direct, durable)"]
            DLQ["order_dlq<br/>(durable)"]
        end

        Worker["Inventory Worker<br/>(workers/inventoryWorker.js)<br/>prefetch(1), manual ACK"]
    end

    subgraph Planned["Planned Future Components"]
        direction TB
        Geo["Redis GEO<br/>Dark Store &amp; Rider Matching"]
        RateLimit["Redis Rate Limiter"]
        Dispatch["Dispatch Worker"]
        Observability["Metrics &amp; Observability"]
    end

    Client -->|"GET /products/:storeId"| API
    Client -->|"POST /test-order"| API

    API -->|"1. Cache lookup / set (EX 300)"| Redis
    API -->|"2. Fallback query on Cache MISS"| PG
    API -->|"Publish order.created (persistent)"| Ex

    Ex -->|"routing: order.created"| OQ
    OQ -->|"Consume"| Worker

    Worker -->|"Transaction: idempotency check,<br/>atomic stock update, insert order"| PG

    Worker -->|"Temporary error &amp; retry &lt; 3<br/>(publisher confirm)"| RetryEx
    RetryEx -->|"routing: order.retry"| RetryQ
    RetryQ -->|"After 60s TTL expires<br/>(DLX back to orders_exchange)"| Ex

    Worker -->|"Permanent error OR retry &gt;= 3<br/>(nack requeue=false)"| DLX
    OQ -.->|"x-dead-letter-exchange"| DLX
    DLX -->|"routing: order.failed"| DLQ

    API -.->|"Planned"| RateLimit
    API -.->|"Planned"| Geo
    Worker -.->|"Planned"| Dispatch
    Implemented -.->|"Planned"| Observability

    classDef planned fill:#f4f4f5,stroke:#71717a,stroke-dasharray: 5 5,color:#3f3f46;
    class Geo,RateLimit,Dispatch,Observability planned;
```

---

## Why This Architecture?

Every technology choice in this system addresses a specific bottleneck and carries deliberate trade-offs:

### 1. Why Redis instead of querying PostgreSQL for every product request?
- **Reason:** Catalog reads vastly outnumber order writes in quick-commerce. Serving `GET /products/:storeId` from Redis (`EX: 300`) eliminates repeated SQL queries and reduces read latency.
- **Trade-off / Limitation:** Cache-aside introduces **eventual consistency**—stock updates in PostgreSQL are not immediately reflected in Redis until the 5-minute TTL expires or explicit cache invalidation is added. Redis also adds another stateful dependency to operate.

### 2. Why RabbitMQ instead of processing every order synchronously?
- **Reason:** Decoupling `POST /test-order` from inventory deduction via `orders_exchange` and `order_queue` absorbs traffic bursts without blocking the Express event loop or timing out client requests.
- **Trade-off / Limitation:** The client receives `202 Accepted` rather than immediate final confirmation, requiring asynchronous status tracking (e.g., polling or WebSockets, not yet implemented). RabbitMQ also adds broker management and message-schema versioning overhead.

### 3. Why PostgreSQL transactions for inventory consistency?
- **Reason:** Order processing performs multiple dependent steps: checking for duplicate `order_id`, deducting product `stock`, and inserting the confirmed `orders` row. Wrapping these in `BEGIN` / `COMMIT` / `ROLLBACK` guarantees all-or-nothing durability.
- **Trade-off / Limitation:** Row-level locks held during transactions can increase contention on hot SKUs (popular items in a single dark store) under extreme concurrency.

### 4. Why atomic conditional updates (`stock >= quantity`) to prevent overselling?
- **Reason:** Checking stock in JavaScript (`SELECT stock` followed by `UPDATE`) creates a classic Time-of-Check to Time-of-Use (TOCTOU) race condition. `UPDATE products SET stock = stock - $1 WHERE store_id = $2 AND name = $3 AND stock >= $1 RETURNING id` delegates atomicity to PostgreSQL's row lock.
- **Trade-off / Limitation:** Simple and lock-safe for single-item orders, though multi-item carts would require consistent lock ordering (e.g., sorting by `product_id`) to avoid deadlocks.

### 5. Why separate workers from the Express API?
- **Reason:** `workers/inventoryWorker.js` runs independently of `api/server.js` with `channel.prefetch(1)`. Backpressure in PostgreSQL slows down worker consumption without degrading API health checks or product browsing.
- **Trade-off / Limitation:** Separate processes require independent process supervision, deployment coordination, and log aggregation.

### 6. Why retry queues and Dead Letter Queues (DLQ)?
- **Reason:** Blindly requeuing failed messages (`nack(..., true)`) creates tight CPU/network loops that worsen outages. Using a 60-second TTL retry queue (`order_retry_queue`) provides backoff, while `orders_dlx` / `order_dlq` isolates permanent failures and exhausted retries (`MAX_RETRIES = 3`).
- **Trade-off / Limitation:** A fixed 60-second TTL is simpler than exponential backoff, and DLQ messages require operational tooling or manual replay to resolve.

### 7. Why Docker Compose for local infrastructure orchestration?
- **Reason:** Spinning up Redis 7, RabbitMQ 3 (with Management UI), and PostgreSQL 15 with pinned images, healthchecks, and persistent volumes ensures any engineer can reproduce the exact topology in one command.
- **Trade-off / Limitation:** Docker Compose is designed for single-host local/staging environments; production multi-node deployments require Kubernetes or managed cloud services.

---

## Implementation Details

### Technology Stack

| Layer | Technology | Version / Image |
| :--- | :--- | :--- |
| API Server | Node.js & Express.js | `express ^5.3.0` |
| Caching | Redis | `redis:7-alpine` (`redis ^6.4.0`) |
| Message Broker | RabbitMQ | `rabbitmq:3-management` (`amqplib ^2.4.5`) |
| Primary Database | PostgreSQL | `postgres:15-alpine` (`pg ^8.23.1`) |
| Orchestration | Docker Compose | `docker-compose.yml` |
| Language | JavaScript (CommonJS) | Node.js |

### Implemented Features

- **Express REST API (`api/server.js`, `api/productRoutes.js`):** Listens on port `3001`, initializes Redis, PostgreSQL, and RabbitMQ on startup, and exposes health, product catalog, and test-order endpoints.
- **Redis Cache-Aside Product Retrieval (`api/productRoutes.js`):** Checks `products:<storeId>` in Redis; on cache miss, queries PostgreSQL and caches the result with a 300-second expiration (`EX: 300`).
- **PostgreSQL Persistence (`config/db.js`, `workers/inventoryWorker.js`):** Uses a `pg.Pool` connection pool for catalog reads and transactional order/inventory writes.
- **RabbitMQ Topic Exchange & Durable Queues (`config/rabbitmq.js`):** Declares durable `orders_exchange` (`topic`), `order_queue`, `orders_dlx` (`direct`), `order_dlq`, `orders_retry_exchange` (`direct`), and `order_retry_queue`.
- **Asynchronous Inventory Worker (`workers/inventoryWorker.js`):** Consumes `order_queue` with `prefetch(1)` and manual acknowledgements (`noAck: false`).
- **Transactional Inventory Updates:** Executes `BEGIN`, duplicate check, conditional stock decrement (`stock >= $1`), order insert (`CONFIRMED`), and `COMMIT` (or `ROLLBACK` on failure).
- **Duplicate Order Protection:** Queries `orders` by `order_id` before modifying stock; duplicates are rolled back, logged, and acknowledged to prevent reprocessing.
- **Dead Letter Exchange & DLQ:** `order_queue` routes rejected messages (`nack` with `requeue: false`) to `orders_dlx` (`order.failed`) -> `order_dlq`.
- **Temporary vs. Permanent Failure Classification:** Classifies invalid payloads and missing/insufficient stock as `PERMANENT`; classifies network/DB error codes (`ECONNREFUSED`, `ECONNRESET`, `ETIMEDOUT`, `EHOSTUNREACH`, `ENETUNREACH`, `57P01`, `57P02`, `57P03`, `53300`, `40001`, `40P01`) as temporary.
- **60-Second TTL Retry Queue & Bounded Retries:** Publishes temporary failures to `orders_retry_exchange` (`order.retry`) with `x-retry-count` up to `MAX_RETRIES = 3`; after 60,000 ms, RabbitMQ dead-letters the message back to `orders_exchange` (`order.created`).
- **Publisher Confirmations for Retry Publication:** Uses `connection.createConfirmChannel()` and `await channel.waitForConfirms()` before acknowledging the original message during retry handoff.

---

## Project Workflow

### End-to-End Order Lifecycle

1. Client sends `POST /test-order` to the Express API.
2. Express publishes the order payload (`persistent: true`) to `orders_exchange` with routing key `order.created` and responds with `202 Accepted`.
3. RabbitMQ routes the message into `order_queue`.
4. `inventoryWorker.js` receives one message (`prefetch(1)`), validates fields, and opens a PostgreSQL transaction.
5. Worker checks `orders` for an existing `order_id`, atomically decrements `products.stock`, inserts the `CONFIRMED` order, commits, and sends `channel.ack(message)`.
6. On failure, the worker inspects the error type and `x-retry-count` header to either schedule a 60s TTL retry or dead-letter the message to `order_dlq`.

### 1. Successful Order Processing

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant API as Express API
    participant RMQ as RabbitMQ (orders_exchange -> order_queue)
    participant W as Inventory Worker
    participant DB as PostgreSQL

    C->>API: POST /test-order
    API->>RMQ: publish("orders_exchange", "order.created", order)
    API-->>C: 202 Accepted

    RMQ->>W: Deliver message (prefetch=1)
    W->>DB: BEGIN
    W->>DB: SELECT order_id FROM orders WHERE order_id = $1
    DB-->>W: 0 rows (not a duplicate)
    W->>DB: UPDATE products SET stock = stock - qty WHERE ... AND stock >= qty
    DB-->>W: 1 row (productId)
    W->>DB: INSERT INTO orders (..., status='CONFIRMED')
    W->>DB: COMMIT
    W->>RMQ: channel.ack(message)
```

### 2. Permanent Failure Handling

```mermaid
sequenceDiagram
    autonumber
    participant RMQ as order_queue
    participant W as Inventory Worker
    participant DB as PostgreSQL
    participant DLX as orders_dlx -> order_dlq

    RMQ->>W: Deliver message
    alt Invalid order payload
        W->>W: Throw PERMANENT error ("Invalid order data")
    else Product missing or insufficient stock
        W->>DB: BEGIN & duplicate check
        W->>DB: UPDATE products ... AND stock >= qty
        DB-->>W: 0 rows
        W->>DB: ROLLBACK
        W->>W: Throw PERMANENT error
    end
    W->>RMQ: channel.nack(message, false, false)
    RMQ->>DLX: Dead-letter via orders_dlx (order.failed)
```

### 3. Temporary Failure and Retry Handling

```mermaid
sequenceDiagram
    autonumber
    participant OQ as order_queue
    participant W as Inventory Worker
    participant DB as PostgreSQL
    participant RE as orders_retry_exchange -> order_retry_queue (60s TTL)
    participant DLX as orders_dlx -> order_dlq

    OQ->>W: Deliver message (x-retry-count = N)
    W->>DB: Attempt connection / transaction
    DB-->>W: Temporary error (e.g. ECONNREFUSED, 57P01, 40P01)

    alt N < 3 (MAX_RETRIES)
        W->>RE: publish("orders_retry_exchange", "order.retry", x-retry-count = N + 1)
        W->>RE: await channel.waitForConfirms()
        W->>OQ: channel.ack(original message)
        Note over RE,OQ: Message waits 60s in order_retry_queue,<br/>then expires back to orders_exchange (order.created)
    else N >= 3 or unknown error
        W->>OQ: channel.nack(message, false, false)
        OQ->>DLX: Route to order_dlq (order.failed)
    end
```

---

## Repository and Setup

### Project Folder Structure

```text
quick-commerce/
├── api/
│   ├── productRoutes.js       # GET /products/:storeId with Redis cache-aside
│   └── server.js              # Express server (:3001), /health, /test-order
├── config/
│   ├── db.js                  # PostgreSQL connection pool & health check
│   ├── rabbitmq.js            # Exchanges, queues, DLX/TTL setup & publisher
│   └── redis.js               # Redis client & connection helper
├── workers/
│   └── inventoryWorker.js     # Transactional order consumer, retries & DLQ
├── .env.example               # Environment variable template for Docker Compose
├── .gitignore
├── docker-compose.yml         # Redis 7, RabbitMQ 3 Management, PostgreSQL 15
├── package-lock.json
└── package.json
```

### Prerequisites

- **Node.js** (v18+ recommended)
- **Docker** and **Docker Compose**

### 1. Installation

```bash
git clone <your-repository-url>
cd quick-commerce
npm install
```

### 2. Environment Configuration

Copy `.env.example` to `.env`:

```bash
cp .env.example .env
```

> **Note:** `docker-compose.yml` reads `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB` from `.env`. Make sure your `.env` values match the local development credentials configured in `config/db.js` (`qc_user` / `qc_dev_password` / `quick_commerce`) and `config/rabbitmq.js` (`qc_user` / `qc_dev_password`).

### 3. Start Infrastructure with Docker Compose

```bash
docker compose up -d
```

Verify all containers are running and healthy:

```bash
docker compose ps
```

Services exposed locally:
- **PostgreSQL:** `localhost:5432`
- **Redis:** `localhost:6379`
- **RabbitMQ AMQP:** `localhost:5672`
- **RabbitMQ Management UI:** `http://localhost:15672`

### 4. Database Tables

Ensure the `products` and `orders` tables exist in the `quick_commerce` database (matching the queries in `api/productRoutes.js` and `workers/inventoryWorker.js`):

- `products`: `id`, `store_id`, `name`, `stock`
- `orders`: `order_id`, `user_id`, `store_id`, `product_id`, `quantity`, `status`

### 5. Start the API Server and Inventory Worker

Run each in a separate terminal:

```bash
# Terminal 1: Start Express API (port 3001)
node api/server.js

# Terminal 2: Start Inventory Worker
node workers/inventoryWorker.js
```

### Existing API Endpoints

| Method | Endpoint | Description | Response |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Service health check | `200 OK` with `{ status: "OK", message: "Quick Commerce API is running" }` |
| `GET` | `/products/:storeId` | Fetch store products via Redis cache-aside (`EX: 300`) or PostgreSQL | `200 OK` with `{ source, products }` |
| `POST` | `/test-order` | Publishes a sample order (`ORD101`, `store101`, `Milk`, `qty: 2`) to RabbitMQ | `202 Accepted` with `{ message, order }` |

### Verification Commands

```bash
# 1. Health check
curl http://localhost:3001/health

# 2. First request (Cache MISS -> PostgreSQL), second request (Cache HIT -> Redis)
curl http://localhost:3001/products/store101
curl http://localhost:3001/products/store101

# 3. Publish test order to RabbitMQ
curl -X POST http://localhost:3001/test-order
```

---

## Testing as System Design Validation

`package.json` does not currently include an automated test runner; validation is performed by exercising the running API, worker, and Docker containers directly:

| Test | System design concept validated | How to verify in this project |
| :--- | :--- | :--- |
| **Cache hit/miss** | Caching strategy | Call `GET /products/store101` twice; verify `source` changes from `"PostgreSQL"` (`Cache MISS`) to `"Redis Cache"` (`Cache HIT`). |
| **Concurrent stock updates** | Inventory consistency | Send concurrent orders for an item with limited `stock`; verify PostgreSQL prevents negative stock and only valid transactions commit. |
| **Duplicate order** | Idempotency | Trigger `POST /test-order` multiple times with the same `orderId` (`ORD101`); verify the worker logs `Duplicate order ignored: ORD101` and does not deduct stock twice. |
| **PostgreSQL outage** | Fault tolerance | Stop `qc-postgres` (`docker stop qc-postgres`), publish an order, and observe `ECONNREFUSED` classification into the retry path. |
| **TTL retry** | Delayed retry processing | Observe `order_retry_queue` holding the failed message for 60 seconds before dead-lettering it back to `order_queue`. |
| **Maximum retry** | Bounded retry policy | Keep `qc-postgres` stopped across 3 attempts (`x-retry-count` 1 -> 2 -> 3) and verify retries stop at `MAX_RETRIES = 3`. |
| **DLQ routing** | Failure isolation | Inspect `order_dlq` in RabbitMQ Management (`http://localhost:15672`) after a permanent failure or exhausted retries. |

---

## Current Status and Roadmap

### Implemented Components
- Express REST API (`api/server.js`, `api/productRoutes.js`)
- Redis cache-aside product catalog (`config/redis.js`)
- PostgreSQL connection pool and transactional order/stock persistence (`config/db.js`, `workers/inventoryWorker.js`)
- RabbitMQ topic exchange, durable queues, 60s TTL retry exchange/queue, DLX/DLQ, and publisher confirmations (`config/rabbitmq.js`)
- Independent `inventoryWorker.js` with idempotency, atomic stock updates, and error classification
- Docker Compose infrastructure (`docker-compose.yml`)

### Currently Under Development
- Automated SQL schema migrations and seed scripts for `products` and `orders`
- Dynamic request-body validation and cart/order endpoints beyond `/test-order`
- Automated integration test suite in `package.json`

### Future Architectural Enhancements
- **Redis GEO-based nearby store discovery:** Match customers to the closest dark store within delivery radius using `GEOADD` / `GEOSEARCH`.
- **Delivery partner location matching:** Track real-time rider coordinates to assign nearby couriers.
- **Dispatch worker:** Dedicated RabbitMQ consumer triggered after `CONFIRMED` orders to handle rider assignment and delivery state transitions.
- **Redis-based rate limiting:** Protect API endpoints from abuse and traffic spikes using sliding-window or token-bucket counters.
- **Load testing using k6:** Benchmark throughput, cache hit ratios, and stock-lock contention under simulated concurrency.
- **Monitoring and observability:** Structured logging, Prometheus metrics, and queue-depth / DLQ alerting.

---

## Learning Outcomes

- Translating theoretical distributed-system patterns (cache-aside, idempotency, dead-lettering, bounded retries) into working backend code.
- Preventing inventory race conditions using PostgreSQL transactions and atomic conditional updates rather than fragile in-memory checks.
- Designing resilient RabbitMQ topologies that separate **transient infrastructure failures** from **permanent business failures**.
- Balancing latency, consistency, and operational complexity across Redis, RabbitMQ, and PostgreSQL.
