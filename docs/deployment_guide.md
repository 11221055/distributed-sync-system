# Deployment Guide

## Prasyarat
- Python 3.10+
- Docker & Docker Compose
- Redis (atau gunakan `docker-compose`)

## Langkah Docker Compose
1. Salin `.env.example` menjadi `.env` dan sesuaikan.
2. Jalankan:
   ```bash
   docker compose -f docker/docker-compose.yml --env-file .env up --build
   ```
3. Akses:
   - Lock nodes: `http://localhost:8001`, `:8002`, `:8003`
   - Queue nodes: `http://localhost:9001..9003`
   - Cache nodes: `http://localhost:9101..9102`
   - Metrics: `/metrics` pada masing-masing node (via Prometheus client).

## Troubleshooting
- **Tidak bisa acquire karena "not leader"**: kirim request ke node yang saat ini menjadi leader (`/raft/role`).
- **Queue tidak memproses**: pastikan consumer group ada atau gunakan param `group`.
- **Cache tidak konsisten**: cek Redis pub/sub channel `CACHE_BCAST` dan konektivitas antar node.
- **Redis down**: semua komponen tetap menerima request tetapi persistence dan pub/sub akan gagal (periksa logs).