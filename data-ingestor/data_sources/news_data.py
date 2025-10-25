# data_sources/news_data.py

import os
import asyncio
import logging
import httpx
from datetime import datetime, timedelta
from kafka_producer import kafka_producer

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- Configuration ---
NEWS_API_KEY = os.getenv("NEWS_API_KEY")
KAFKA_TOPIC = "raw-news-data"
POLL_INTERVAL_SECONDS = 3600  # Poll every hour
NEWS_KEYWORDS = "inflation OR interest rate OR market OR crypto OR stock OR economy"

async def fetch_and_produce_news():
    """
    Fetches news from NewsAPI and produces each article to Kafka.
    """
    if not NEWS_API_KEY:
        logging.warning("NEWS_API_KEY is not set. Skipping news fetching.")
        return

    url = "https://newsapi.org/v2/everything"
    # Fetch news from the last hour to avoid duplicates on restart
    from_date = (datetime.utcnow() - timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%S')
    
    params = {
        "q": NEWS_KEYWORDS,
        "language": "en",
        "sortBy": "publishedAt",
        "apiKey": NEWS_API_KEY,
        "from": from_date
    }

    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(url, params=params)
            response.raise_for_status()  # Raise exception for 4xx/5xx errors
            data = response.json()
            articles = data.get("articles", [])
            
            logging.info(f"Fetched {len(articles)} new articles.")
            
            for article in articles:
                news_item = {
                    "source": article.get("source", {}).get("name"),
                    "author": article.get("author"),
                    "title": article.get("title"),
                    "description": article.get("description"),
                    "url": article.get("url"),
                    "published_at": article.get("publishedAt"),
                    "content": article.get("content")
                }
                kafka_producer.send(KAFKA_TOPIC, value=news_item)

    except httpx.HTTPStatusError as e:
        logging.error(f"HTTP error fetching news: {e.response.status_code} - {e.response.text}")
    except Exception as e:
        logging.error(f"An error occurred while fetching news: {e}")

async def run_news_polling():
    """
    Periodically calls the news fetching function.
    """
    logging.info("Starting news polling service...")
    while True:
        await fetch_and_produce_news()
        logging.info(f"News polling finished. Sleeping for {POLL_INTERVAL_SECONDS} seconds.")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)