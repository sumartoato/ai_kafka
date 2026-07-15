# AI Kafka

Event-driven microservice menggunakan **Apache Kafka**, **Node.js (Express)**, dan **MariaDB**.

## Daftar Isi

- [Arsitektur](#arsitektur)
- [Struktur Proyek](#struktur-proyek)
- [Prerequisites](#prerequisites)
- [1. Install Kafka Broker (Docker Compose)](#1-install-kafka-broker-docker-compose)
- [2. Setup Database MariaDB](#2-setup-database-mariadb)
- [3. Docker Compose (Kafka + ZK + Kafka-UI)](#3-docker-compose-kafka--zk--kafka-ui)
- [4. Deploy via PM2](#4-deploy-via-pm2)
- [5. API Endpoints](#5-api-endpoints)
- [6. CRUD Order dengan Database Real](#6-crud-order-dengan-database-real)
- [Testing](#testing)
- [Environment Variables](#environment-variables)
- [Troubleshooting](#troubleshooting)

---

## Arsitektur

```
┌──────────┐    ┌──────────────┐    ┌─────────────────┐    ┌──────────────────┐
│  Client  │───▶│ Express API  │───▶│ Kafka Producer  │───▶│  Kafka Broker    │
│ (HTTP)   │    │ (src/app.js) │    │ (order/payment) │    │ (localhost:9092) │
└──────────┘    └──────┬───────┘    └─────────────────┘    └────────┬─────────┘
                       │                                            │
                       ▼                                            ▼
                ┌──────────────┐                            ┌─────────────────┐
                │   MariaDB    │                            │ Kafka Consumer  │
                │ (ai_kafka)   │                            │ (order/payment/ │
                │  orders tbl  │                            │  notification)  │
                └──────────────┘                            └────────┬────────┘
                                                                     │
                                                                     ▼
                                                              ┌──────────────────┐
                                                              │   Handler Logic  │
                                                              │ (stok, email,    │
                                                              │  update status)  │
                                                              └──────────────────┘
```

**Alur Event:**

```
POST /api/orders → order.created (Kafka) → orderCreatedHandler
  → reduceStock + payment.processed (Kafka) → paymentSuccessHandler
    → updateStatus('paid') + notification.send (Kafka) → emailService
```

---

## Struktur Proyek

```
ai_kafka/
│
├── docker-compose.yml        # Kafka + ZooKeeper + Kafka-UI
├── ecosystem.config.js       # PM2 config
├── package.json
├── .env                      # Environment variables
├── .env.example
├── .gitignore
├── README.md
│
├── src/
│   ├── index.js              # Entry point
│   ├── app.js                # Express app & routes
│   │
│   ├── config/
│   │   ├── kafka.config.js   # KafkaJS client config
│   │   └── env.js            # Environment loader
│   │
│   ├── db/
│   │   ├── index.js          # MariaDB connection pool
│   │   └── order.model.js    # Order CRUD model
│   │
│   ├── producers/
│   │   ├── order.producer.js
│   │   ├── payment.producer.js
│   │   └── notification.producer.js
│   │
│   ├── consumers/
│   │   ├── order.consumer.js
│   │   ├── payment.consumer.js
│   │   └── notification.consumer.js
│   │
│   ├── services/
│   │   ├── order.service.js  # Business logic order
│   │   ├── email.service.js  # Nodemailer SMTP
│   │   └── stock.service.js  # Stok barang
│   │
│   ├── handlers/
│   │   ├── orderCreated.handler.js
│   │   ├── paymentSuccess.handler.js
│   │   └── paymentFailed.handler.js
│   │
│   ├── topics/
│   │   └── topics.js         # Kafka topic constants
│   │
│   └── utils/
│       ├── logger.js         # Pino logger
│       └── helper.js         # generateId, sleep
│
├── tests/
│   └── smoke.test.js
│
└── logs/
```

---

## Prerequisites

```bash
# Cek prasyarat
node -v          # v18+ ✓
java -version    # Untuk Kafka native (tidak perlu jika pakai Docker)
mysql -u root -e "SELECT 1"  # MariaDB running ✓
docker --version # Jika pakai Docker (recommended) ✓
pm2 -v           # Untuk production deployment ✓
```

---

## 1. Install Kafka Broker (Docker Compose)

Metode **recommended**: Kafka via Docker Compose (tidak perlu install Java native).

```bash
cd /home/sumarto/projects/dev/ai_kafka

# Start Kafka, ZooKeeper, dan Kafka-UI
sudo docker compose up -d

# Cek status
sudo docker compose ps

# Output:
# NAME        IMAGE                          PORTS
# kafka       confluentinc/cp-kafka:7.9.0    0.0.0.0:9092->9092/tcp
# kafka-ui    provectuslabs/kafka-ui:latest  0.0.0.0:8080->8080/tcp
# zookeeper   confluentinc/cp-zookeeper:7.9.0 0.0.0.0:2181->2181/tcp
```

**Kafka-UI** tersedia di: http://localhost:8080

**Commands:**

```bash
npm run kafka:up      # Start semua containers
npm run kafka:down    # Stop semua containers
npm run kafka:logs    # Tail log Kafka
```

### Alternatif: Install Kafka Native (jika ingin tanpa Docker)

```bash
# Install Java
sudo apt-get install -y default-jdk

# Download Kafka 3.9.0
wget https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz
tar -xzf kafka_2.13-3.9.0.tgz -C /opt
sudo mv /opt/kafka_2.13-3.9.0 /opt/kafka

# Start ZooKeeper
cd /opt/kafka
bin/zookeeper-server-start.sh -daemon config/zookeeper.properties

# Start Kafka Broker
bin/kafka-server-start.sh -daemon config/server.properties

# Create topics
bin/kafka-topics.sh --create --topic order.created \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
bin/kafka-topics.sh --create --topic payment.processed \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
bin/kafka-topics.sh --create --topic notification.send \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

---

## 2. Setup Database MariaDB

```bash
# Masuk ke MySQL/MariaDB
sudo mysql -u root

# Buat database
CREATE DATABASE IF NOT EXISTS ai_kafka
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

# Buat tabel orders
USE ai_kafka;
CREATE TABLE IF NOT EXISTS orders (
  id          VARCHAR(64) PRIMARY KEY,
  customer    VARCHAR(255) NOT NULL DEFAULT '',
  email       VARCHAR(255) NOT NULL DEFAULT '',
  items       JSON NOT NULL,
  total       DECIMAL(15,2) NOT NULL DEFAULT 0,
  status      ENUM('pending','paid','failed','cancelled') NOT NULL DEFAULT 'pending',
  created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  updated_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

# Verifikasi
SHOW TABLES;
DESC orders;
```

### Koneksi Database (src/db/index.js)

Menggunakan `mysql2/promise` dengan connection pool:

```js
const pool = mysql.createPool({
  host: env.DB_HOST,      // localhost
  port: env.DB_PORT,      // 3306
  user: env.DB_USER,      // root / ato
  password: env.DB_PASS,
  database: env.DB_NAME,  // ai_kafka
  connectionLimit: 10,
});
```

---

## 3. Docker Compose (Kafka + ZK + Kafka-UI)

File `docker-compose.yml` menyediakan 3 service:

| Service     | Image                          | Port  | Fungsi                        |
|-------------|--------------------------------|-------|-------------------------------|
| zookeeper   | confluentinc/cp-zookeeper:7.9.0 | 2181  | Koordinasi Kafka cluster      |
| kafka       | confluentinc/cp-kafka:7.9.0     | 9092  | Message broker                |
| kafka-ui    | provectuslabs/kafka-ui:latest   | 8080  | Web UI untuk manage Kafka     |

```bash
# Start semua service
sudo docker compose up -d

# Stop semua service
sudo docker compose down

# Lihat log
sudo docker compose logs -f kafka

# Hapus volume data (reset Kafka)
sudo docker compose down -v
```

---

## 4. Deploy via PM2

### Install Dependencies

```bash
cd /home/sumarto/projects/dev/ai_kafka
npm install
```

### PM2 Ecosystem Config (`ecosystem.config.js`)

```js
module.exports = {
  apps: [{
    name: 'ai-kafka',
    script: 'src/index.js',
    cwd: '/home/sumarto/projects/dev/ai_kafka',
    instances: 1,
    exec_mode: 'fork',
    env: { NODE_ENV: 'production', PORT: 3002 },
    env_file: '.env',
    error_file: './logs/err.log',
    out_file: './logs/out.log',
    max_restarts: 10,
    restart_delay: 5000,
  }]
};
```

### Commands PM2

```bash
npm run pm2:start     # Start via PM2
npm run pm2:stop      # Stop
npm run pm2:restart   # Restart
npm run pm2:logs      # Tail logs
npm run pm2:status    # Status semua apps

# Atau langsung:
pm2 start ecosystem.config.js
pm2 status
pm2 logs ai-kafka
pm2 monit            # Monitoring real-time
```

### Auto-start saat reboot

```bash
pm2 startup
pm2 save
```

---

## 5. API Endpoints

### Base URL: `http://localhost:3002`

| Method   | Endpoint                    | Deskripsi                          |
|----------|-----------------------------|-------------------------------------|
| `GET`    | `/health`                   | Health check                        |
| `POST`   | `/api/orders`               | Buat order baru                     |
| `GET`    | `/api/orders`               | List orders (dengan pagination)     |
| `GET`    | `/api/orders/:id`           | Detail order                        |
| `PATCH`  | `/api/orders/:id/cancel`    | Batalkan order (hanya pending)      |
| `DELETE`  | `/api/orders/:id`           | Hapus order                         |

### Contoh Request

```bash
# Health check
curl http://localhost:3002/health

# Buat order
curl -X POST http://localhost:3002/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "id": "ORD-001",
    "customer": "Sumarto",
    "email": "sumarto@test.com",
    "items": [{"productId": "p1", "quantity": 2, "name": "Kopi"}],
    "total": 50000
  }'

# List orders (dengan filter status)
curl "http://localhost:3002/api/orders?page=1&limit=10"
curl "http://localhost:3002/api/orders?status=pending"

# Detail order
curl http://localhost:3002/api/orders/ORD-001

# Cancel order
curl -X PATCH http://localhost:3002/api/orders/ORD-001/cancel

# Hapus order
curl -X DELETE http://localhost:3002/api/orders/ORD-001
```

### Response Format

```json
{
  "success": true,
  "data": {
    "id": "ORD-001",
    "customer": "Sumarto",
    "email": "sumarto@test.com",
    "items": [...],
    "total": 50000,
    "status": "pending",
    "created_at": "2026-07-15T14:13:55.000Z",
    "updated_at": "2026-07-15T14:13:55.000Z"
  }
}
```

List response:

```json
{
  "success": true,
  "orders": [...],
  "total": 1,
  "page": 1,
  "limit": 20
}
```

---

## 6. CRUD Order dengan Database Real

### Layer Arsitektur

```
routes (app.js)
  └── services/order.service.js    → Business logic + validasi
       ├── db/order.model.js       → Query database MariaDB
       └── producers/*.js          → Kirim event Kafka
            └── handlers/*.js      → Process event + update DB
```

### Order Model (`src/db/order.model.js`)

Method yang tersedia:

| Method            | Fungsi                                |
|-------------------|---------------------------------------|
| `create(data)`    | Insert order baru dengan status pending |
| `findById(id)`    | Cari order by ID                      |
| `findAll(opts)`   | List orders dengan pagination + filter |
| `updateStatus(id)`| Update status order                   |
| `delete(id)`      | Hapus order dari database             |
| `count(status)`   | Hitung total orders (opsional filter) |

### Event Flow setelah Database

```
POST /api/orders
  → order.service.createOrder()
    → OrderModel.create()         // Simpan ke MariaDB
    → sendOrderCreated()          // Kirim ke Kafka topic order.created
      → orderCreatedHandler()
        → reduceStock()
        → sendPaymentProcessed()  // Kirim ke Kafka topic payment.processed
          → paymentSuccessHandler()
            → OrderModel.updateStatus('paid')  // Update DB
            → sendNotification()  // Kirim email via SMTP
```

---

## Testing

### Unit & Integration Tests

```bash
# Jalankan semua test
npm test

# Test dengan watch mode
npm run test:watch
```

Test mencakup:
- Mock KafkaJS (tidak perlu broker sungguhan)
- Mock mysql2 (tidak perlu DB sungguhan)
- Health endpoint
- CRUD endpoint response
- Topic exports
- Config validation

### Manual Test via Curl

Lihat bagian [API Endpoints](#5-api-endpoints) untuk contoh.

---

## Environment Variables

| Variable            | Default        | Deskripsi                          |
|---------------------|----------------|-------------------------------------|
| `NODE_ENV`          | development    | Environment mode                    |
| `PORT`              | 3002           | HTTP server port                    |
| `KAFKA_BROKERS`     | localhost:9092 | Kafka broker address                |
| `KAFKA_CLIENT_ID`   | ai-kafka-app   | Kafka client ID                     |
| `KAFKA_GROUP_ID`    | ai-kafka-group | Kafka consumer group ID             |
| `DB_HOST`           | localhost      | MariaDB host                        |
| `DB_PORT`           | 3306           | MariaDB port                        |
| `DB_USER`           | root           | MariaDB user                        |
| `DB_PASS`           | (empty)        | MariaDB password                    |
| `DB_NAME`           | ai_kafka       | MariaDB database name               |
| `SMTP_HOST`         | smtp.mailtrap.io | SMTP server untuk email           |
| `SMTP_PORT`         | 587            | SMTP port                           |
| `SMTP_USER`         | (empty)        | SMTP username                       |
| `SMTP_PASS`         | (empty)        | SMTP password                       |
| `LOG_LEVEL`         | info           | Pino log level                      |

Copy `.env.example` ke `.env` dan sesuaikan:

```bash
cp .env.example .env
```

---

## Troubleshooting

### Kafka Consumers tidak connect

Kafka butuh waktu beberapa detik setelah startup untuk leader election. Consumers akan auto-retry. Cek:

```bash
docker compose logs kafka
```

### Port 3002 sudah dipakai

```bash
# Cek port
sudo ss -tlnp | grep 3002

# Ganti port di .env
PORT=3003
```

### MariaDB connection refused

```bash
# Cek status MariaDB
sudo systemctl status mariadb

# Cek user & password
sudo mysql -u root -e "SELECT user, host FROM mysql.user;"

# Grant akses jika perlu
sudo mysql -u root -e "GRANT ALL PRIVILEGES ON ai_kafka.* TO 'ato'@'localhost' IDENTIFIED BY 'password'; FLUSH PRIVILEGES;"
```

### Test gagal karena mock

Jika ada perubahan pada struktur model, update mock di `tests/smoke.test.js` bagian `mockExecute`.

### Reset semua data

```bash
# Hapus data Kafka
sudo docker compose down -v

# Truncate table orders
sudo mysql -u root -e "TRUNCATE ai_kafka.orders;"

# Restart app
pm2 restart ai-kafka
```

---

## Quick Start (Dari Awal)

```bash
# 1. Clone / masuk ke project
cd /home/sumarto/projects/dev/ai_kafka

# 2. Install dependencies
npm install

# 3. Setup database
sudo mysql -u root -e "CREATE DATABASE IF NOT EXISTS ai_kafka CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
sudo mysql -u root ai_kafka < sql/schema.sql   # (jika ada file schema)

# 4. Copy environment & edit sesuai kebutuhan
cp .env.example .env

# 5. Start Kafka + ZooKeeper
sudo docker compose up -d

# 6. Jalankan app via PM2
pm2 start ecosystem.config.js

# 7. Test
curl http://localhost:3002/health
```
