from pydantic import BaseModel
import os

class Settings(BaseModel):
    redis_host: str = os.getenv("REDIS_HOST", "localhost")
    redis_port: int = int(os.getenv("REDIS_PORT", "6379"))
    redis_db: int = int(os.getenv("REDIS_DB", "0"))
    tls_enabled: bool = os.getenv("TLS_ENABLED", "false").lower() == "true"
    tls_cert_path: str = os.getenv("TLS_CERT_PATH", "/certs/server.crt")
    tls_key_path: str = os.getenv("TLS_KEY_PATH", "/certs/server.key")
    rbac_secret: str = os.getenv("RBAC_SECRET", "devsecret")

settings = Settings()