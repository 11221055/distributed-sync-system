# Distributed Synchronization System

Implementasi referensi untuk tugas **Sistem Paralel dan Terdistribusi**.
Semua komponen ditulis dengan **Python 3.10+**, **asyncio**, **aiohttp**, dan **Redis**.

## Komponen
- **Distributed Lock Manager (Raft-based)**: shared/exclusive locks, deteksi deadlock, toleransi partition (best-effort) via Redis & heartbeats.
- **Distributed Queue (Consistent Hashing)**: multiple producers/consumers, persistence (Redis), recovery, at-least-once.
- **Distributed Cache (MESI)**: invalidation & update propagation via pub/sub, LRU, metrics.
- **Containerization**: Dockerfile per komponen + docker-compose, scalable.
- **Docs**: arsitektur, OpenAPI spec, deployment guide.
- **Benchmark**: skenario Locust.
- **Tests**: unit, integration (subset).
- **Bonus (dipilih)**: **Security & Encryption** dasar (TLS self-signed + RBAC sederhana).

> Catatan: Ini adalah implementasi edukatif yang menekankan konsep. Untuk produksi, gunakan
> library/produk matang (HashiCorp Consul, etcd, Kafka, Redis Cluster, memcached/Redis, dll).

## Cara Menjalankan (local, tanpa Docker)
1. Pastikan Redis berjalan di `localhost:6379`.
2. Instal deps: `pip install -r requirements.txt`
3. Jalankan 3 node lock manager (port 8001..8003):
   ```bash
   python -m src.nodes.lock_manager --id n1 --port 8001 --peers http://localhost:8002 http://localhost:8003
   python -m src.nodes.lock_manager --id n2 --port 8002 --peers http://localhost:8001 http://localhost:8003
   python -m src.nodes.lock_manager --id n3 --port 8003 --peers http://localhost:8001 http://localhost:8002
   ```
4. Queue nodes (9001..9003):
   ```bash
   python -m src.nodes.queue_node --id q1 --port 9001 --ring q1 q2 q3
   python -m src.nodes.queue_node --id q2 --port 9002 --ring q1 q2 q3
   python -m src.nodes.queue_node --id q3 --port 9003 --ring q1 q2 q3
   ```
5. Cache nodes (9101..9102):
   ```bash
   python -m src.nodes.cache_node --id c1 --port 9101 --peers http://localhost:9102
   python -m src.nodes.cache_node --id c2 --port 9102 --peers http://localhost:9101
   ```

## Docker (disarankan)
```bash
docker compose -f docker/docker-compose.yml --env-file .env up --build
```
Skalakan queue atau cache:
```bash
docker compose up --scale queue=3 --scale cache=2 -d
```

## API
Swagger/OpenAPI: lihat `docs/api_spec.yaml` lalu akses `/openapi.yaml` pada setiap node atau gunakan `docs/deployment_guide.md`.

## Testing
```bash
pytest -q
```

## Benchmark
```bash
locust -f benchmarks/load_test_scenarios.py
```
Baca `benchmarks/load_test_scenarios.py` untuk skenario.

## Link Video
https://youtu.be/I8OjQni4L08
