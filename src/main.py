from fastapi import FastAPI
from src.api.routers.webhook import router as webhook_router

app = FastAPI(
    title="Post Call Processing Service",
    description="Serviço centralizado EDW pós-chamada e política de retentativas multi-tenant da MindFlow",
    version="1.0.0"
)

app.include_router(webhook_router)


@app.get("/health")
@app.get("/health/live")
def health_check():
    return {"status": "ok", "service": "post_call_processing"}

@app.get("/health/ready")
async def health_ready():
    import os
    import httpx
    from fastapi.responses import JSONResponse
    try:
        supabase_url = os.getenv("MASTER_SUPABASE_URL") or os.getenv("SUPABASE_URL")
        supabase_key = os.getenv("MASTER_SUPABASE_SERVICE_KEY") or os.getenv("SUPABASE_SERVICE_ROLE_KEY") or os.getenv("SUPABASE_KEY")
        if supabase_url and supabase_key:
            async with httpx.AsyncClient(timeout=2.5) as client:
                resp = await client.get(
                    f"{supabase_url.rstrip('/')}/rest/v1/",
                    headers={"apikey": supabase_key, "Authorization": f"Bearer {supabase_key}"},
                )
                if resp.status_code >= 500:
                    return JSONResponse(status_code=503, content={"status": "not_ready", "service": "post_call_processing", "reason": f"supabase_status_{resp.status_code}"})
        return {"status": "ready", "service": "post_call_processing"}
    except Exception as e:
        return JSONResponse(status_code=503, content={"status": "not_ready", "service": "post_call_processing", "error": str(e)})


async def _notify_sentinel(request, exc: Exception) -> None:
    try:
        import os
        import httpx
        from datetime import datetime, timezone
        sentinel_url = os.getenv("SENTINEL_URL", "https://sentinel-sentinel-api.bkpxmb.easypanel.host").rstrip("/")
        api_key = os.getenv("SENTINEL_API_KEY", os.getenv("WEBHOOK_API_KEY", ""))
        client_id = request.path_params.get("client_id") or request.query_params.get("client_id")
        payload = {
            "service": "post_call_processing",
            "endpoint": str(request.url.path),
            "client_id": str(client_id) if client_id else None,
            "error_type": type(exc).__name__,
            "error_message": str(exc)[:500],
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        headers = {"x-api-key": api_key} if api_key else {}
        async with httpx.AsyncClient(timeout=2.5) as client:
            await client.post(f"{sentinel_url}/api/v1/alerts", json=payload, headers=headers)
    except Exception:
        pass


@app.exception_handler(Exception)
async def global_exception_handler(request, exc: Exception):
    from fastapi.responses import JSONResponse
    await _notify_sentinel(request, exc)
    return JSONResponse(status_code=500, content={"detail": "Internal Server Error"})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("src.main:app", host="0.0.0.0", port=8000, reload=True)
