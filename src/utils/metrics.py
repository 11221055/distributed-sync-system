from prometheus_client import Counter, Histogram, Gauge

REQ_COUNTER = Counter("dss_requests_total", "Total HTTP requests", ["node", "service", "endpoint", "method"])
REQ_LAT = Histogram("dss_request_latency_seconds", "Latency per endpoint", ["node", "service", "endpoint"])
LOCK_CONTENTION = Counter("dss_lock_contention_total", "Lock contention events", ["resource"])
QUEUE_ACK = Counter("dss_queue_ack_total", "Messages acked", ["queue"])
QUEUE_REDELIVERY = Counter("dss_queue_redelivery_total", "Messages redelivered", ["queue"])
CACHE_HIT = Counter("dss_cache_hit_total", "Cache hits", ["node"])
CACHE_MISS = Counter("dss_cache_miss_total", "Cache misses", ["node"])
CACHE_SIZE = Gauge("dss_cache_size", "Cache entries", ["node"])