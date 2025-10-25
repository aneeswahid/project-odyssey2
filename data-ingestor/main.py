# main.py

import asyncio
import logging
from fastapi import FastAPI, HTTPException
from contextlib import asynccontextmanager
from data_sources.market_data import run_market_data_stream
from data_sources.news_data import run_news_polling
from kafka_producer import kafka_producer

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup logic
    logging.info("Starting data ingestion services...")
    
    # Create background tasks for each data source
    market_data_task = asyncio.create_task(run_market_data_stream())
    news_polling_task = asyncio.create_task(run_news_polling())
    
    yield
    
    # Shutdown logic
    logging.info("Shutting down data ingestion services...")
    market_data_task.cancel()
    news_polling_task.cancel()
    
    try:
        await market_data_task
    except asyncio.CancelledError:
        logging.info("Market data task successfully cancelled.")
        
    try:
        await news_polling_task
    except asyncio.CancelledError:
        logging.info("News polling task successfully cancelled.")

    kafka_producer.close()
    logging.info("Data ingestor shutdown complete.")

app = FastAPI(lifespan=lifespan)

@app.get("/health")
def health_check():
    """Simple health check endpoint."""
    return {"status": "ok"}