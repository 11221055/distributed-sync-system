# Arsitektur Sistem

## Overview
Sistem terdiri dari tiga layanan:
1. **Lock Manager (Raft sketch)**: memastikan koordinasi akses ke resources.
2. **Distributed Queue (Consistent Hashing + Redis Streams)**: distribusi pesan, at-least-once delivery.
3. **Distributed Cache (MESI-like)**: koherensi cache via pub/sub.

Semua layanan mengekspos HTTP API (aiohttp). State persisten via Redis.
Observability: Prometheus metrics endpoints (default on `/metrics` via `prometheus_client` WSGI).

## Diagram Sederhana
```
[Producer/Client]----HTTP---->[Queue Node(s)]----Redis Streams----(persist)
                         \                         ^
                          \----HTTP---->[Lock Manager(s)]----Redis (WFG, locks)
                           \----HTTP---->[Cache Node(s)]<--->Redis (pub/sub data)
```
**Network partition**: layanan tetap berjalan; lock leader dipilih via Raft sketch (demo).

## Algoritma
- **Raft (sketch)** untuk operasi idempotent: append_command saat acquire/release. (Versi demo)
- **Consistent Hashing** untuk memetakan key -> shard queue.
- **MESI**:
  - `SET` -> state `M` pada penulis; broadcast `update` (node lain `S`).
  - `INVALIDATE` -> node lain `I`.
  - Read-through store: Redis.

## Deadlock Detection
Wait-for graph (WFG) disimpan di Redis: `WFG:{owner} -> [pemegang]`. Deteksi siklus dapat dijalankan via job (lihat `tests/integration/test_deadlock.py` untuk contoh).

## RBAC & TLS (Bonus D)
- **RBAC**: header `X-API-KEY` harus cocok `RBAC_SECRET` (middleware dapat ditambahkan di tiap node).
- **TLS**: dapat diaktifkan dengan `TLS_ENABLED=true` dan mount cert/key di container.