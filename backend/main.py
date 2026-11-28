import os
import sys

rutaRaiz = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if rutaRaiz not in sys.path:
    sys.path.insert(0, rutaRaiz)

from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from backend.api.routes import router as correlation_router
from backend.api.auth import router as auth_router
from middleware.api import analysisRouter
from middleware.utils.loggerConfig import setupLogging
import logging

setupLogging(logPara="backend", projectDir=rutaRaiz)
logger = logging.getLogger(__name__)

scheduler = AsyncIOScheduler()

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Initializing ATALA.ia Pair Correlation Backend...")
    from backend.database.models import init_db
    import asyncio
    try:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, init_db)
        logger.info("Database schemas verified successfully.")
        from backend.services.avatarService import ensure_all_user_avatars
        await loop.run_in_executor(None, ensure_all_user_avatars)
    except Exception as e:
        logger.warning(f"Could not verify DB schemas or avatars during startup: {e}")
    # scheduler.start() # TODO: Lo encederemos después cuando el cronjob esté 100% definido
    logger.info("Scheduler ready (paused).")
    yield
    logger.info("Shutting down engine...")
    scheduler.shutdown()

app = FastAPI(
    title="ATALA.ia Pair Correlation Engine",
    description="Backend engine for correlation models and background price updates.",
    version="1.0.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(GZipMiddleware, minimum_size=1024)

app.include_router(correlation_router, prefix="/api/v1")
app.include_router(auth_router, prefix="/api/v1")
app.include_router(analysisRouter.router, prefix="/api/v1", tags=["Analysis"])

@app.get("/")
def read_root():
    return {"status": "ok", "message": "ATALA.ia Engine is running"}

@app.get("/api/v1/ping")
def ping():
    return {"status": "pong"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("backend.main:app", host="0.0.0.0", port=8004, reload=False)
