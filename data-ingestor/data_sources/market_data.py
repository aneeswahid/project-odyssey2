# data_sources/market_data.py

import os
import asyncio
import logging
from polygon import WebSocketClient
from polygon.websocket.models import WebSocketMessage, Market
from kafka_producer import kafka_producer

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- Configuration ---
POLYGON_API_KEY = os.getenv("POLYGON_API_KEY")
KAFKA_TOPIC = "raw-market-data"
# Subscribe to all BTC trades. For more symbols, add to the list.
SUBSCRIPTIONS = ["crypto/T.BTC-USD"] 

def handle_msg(msgs: list[WebSocketMessage]):
    """
    Handles incoming messages from the WebSocket and produces them to Kafka.
    """
    for m in msgs:
        # We are only interested in trade data for now
        if m.event_type == "T":
            trade_data = {
                "event_type": m.event_type,
                "symbol": m.pair,
                "price": m.price,
                "volume": m.size,
                "timestamp": m.timestamp,
                "conditions": m.conditions,
                "exchange": m.exchange,
            }
            kafka_producer.send(KAFKA_TOPIC, value=trade_data)

async def run_market_data_stream():
    """
    Manages the WebSocket client's lifecycle, including reconnection.
    """
    logging.info("Starting market data stream...")
    while True:
        try:
            ws = WebSocketClient(
                api_key=POLYGON_API_KEY,
                market=Market.Crypto,
                subscriptions=SUBSCRIPTIONS,
                process_message=handle_msg
            )
            ws.run()
        except Exception as e:
            logging.error(f"Market data WebSocket error: {e}. Reconnecting in 15 seconds...")
            await asyncio.sleep(15)