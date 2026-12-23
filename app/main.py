import os
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import JSONResponse

# Переменные окружения (значения по умолчанию — для локального запуска)
SERVICE_NAME = os.getenv("SERVICE_NAME", "momentum-strategy")
SERVICE_VERSION = os.getenv("SERVICE_VERSION", "1.0.0")

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    print(f"[startup] {SERVICE_NAME} v{SERVICE_VERSION} is starting...")
    yield
    # Graceful shutdown
    print(f"[shutdown] {SERVICE_NAME} is shutting down gracefully...")

app = FastAPI(
    title="Momentum Strategy Service",
    version=SERVICE_VERSION,
    lifespan=lifespan
)

@app.get("/")
async def root():
    return {
        "service": SERVICE_NAME,
        "version": SERVICE_VERSION,
        "message": "Momentum Strategy API is running"
    }

@app.get("/health")
async def health():
    # В первой версии компонентов нет, поэтому пустой объект
    components = {}

    # Определяем общий статус: если хотя бы один компонент DOWN — DEGRADED
    overall_status = "UP"
    if any(comp.get("status") == "DOWN" for comp in components.values()):
        overall_status = "DEGRADED"

    return JSONResponse(
        status_code=200,
        content={
            "status": overall_status,
            "service": SERVICE_NAME,
            "version": SERVICE_VERSION,
            "components": components
        }
    )