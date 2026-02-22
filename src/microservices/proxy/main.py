import random
import httpx
import uvicorn
import os

from fastapi import FastAPI
from httpx import AsyncClient
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import StreamingResponse

PORT = os.getenv("PORT", 8000)
MONOLITH_URL = os.getenv("MONOLITH_URL", "http://monolith:8080")
MOVIES_SERVICE_URL = os.getenv("MOVIES_SERVICE_URL", "http://movies-service:8081")
EVENTS_SERVICE_URL = os.getenv("EVENTS_SERVICE_URL", "http://events-service:8082")
GRADUAL_MIGRATION = os.getenv("GRADUAL_MIGRATION", "false").lower() == "true"
MOVIES_MIGRATION_PERCENT = int(os.getenv("MOVIES_MIGRATION_PERCENT", "0"))

app = FastAPI(title="Proxy service")

# Эндпоинт для проверки работы proxy-сервиса в kubernetes
@app.get("/health")
def health():
    return {"status": "ok"}

def get_proxy_client():
    # Смотрим, включена ли миграция на микросервис
    if not GRADUAL_MIGRATION:
        return AsyncClient(base_url=MONOLITH_URL)
    else:
        # Выбираем, делать ли запрос к микросервису или к монолиту
        random_percent = random.randint(1, 100)
        return AsyncClient(base_url=MOVIES_SERVICE_URL) if random_percent <= MOVIES_MIGRATION_PERCENT else AsyncClient(base_url=MONOLITH_URL)

# Обрабатываем запрос к стороннему сервису
async def movie_reverse_proxy(request: Request):
    client = get_proxy_client()
    return await proxy_request(request, client)

async def reverse_proxy(request: Request):
    client = AsyncClient(base_url=MONOLITH_URL)
    return await proxy_request(request, client)

async def proxy_request(request: Request, client: AsyncClient):
    url = httpx.URL(path=request.url.path, query=request.url.query.encode("utf-8"))
    rp_req = client.build_request(
        request.method, url, headers=request.headers.raw, content=await request.body()
    )
    rp_resp = await client.send(rp_req, stream=True)
    return StreamingResponse(
        rp_resp.aiter_raw(),
        status_code=rp_resp.status_code,
        headers=rp_resp.headers,
        background=BackgroundTask(rp_resp.aclose),
    )

METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"]
app.add_route("/api/movies", movie_reverse_proxy, METHODS)
app.add_route("/api/movies/{path:path}", movie_reverse_proxy, METHODS)
app.add_route("/api/payments", reverse_proxy, METHODS)
app.add_route("/api/subscriptions", reverse_proxy, METHODS)
app.add_route("/api/users", reverse_proxy, METHODS)

if __name__ == "__main__":
    uvicorn.run(app, port=PORT)
