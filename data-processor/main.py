# main.py

import os
import json
import logging
import atexit
import sys
from datetime import datetime

import pandas as pd
import pandas_ta as ta
from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer
from sqlalchemy import create_engine, text, inspect, Column, String, Float, TIMESTAMP
from sqlalchemy.orm import sessionmaker
from sqlalchemy.ext.declarative import declarative_base

# --- NLTK Setup for Sentiment Analysis ---
import nltk
from nltk.sentiment.vader import SentimentIntensityAnalyzer

# Ensure VADER lexicon is available (Dockerfile should handle this)
try:
    nltk.data.find('sentiment/vader_lexicon.zip')
except LookupError:
    print("VADER lexicon not found. Downloading...")
    nltk.download('vader_lexicon')

# --- Basic Configuration ---
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
load_dotenv()

# --- Kafka Configuration ---
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS").split(',')
RAW_TOPICS = ['raw-market-data', 'raw-news-data']
PROCESSED_TOPIC = 'processed-ml-features'
CONSUMER_GROUP_ID = 'data-processor-group'

# --- TimescaleDB Configuration ---
DB_URI = os.getenv("TIMESCALEDB_URI")
engine = create_engine(DB_URI)
Session = sessionmaker(bind=engine)
db_session = Session()

Base = declarative_base()

# --- Database Model (SQLAlchemy ORM) ---
class ProcessedFeatures(Base):
    __tablename__ = 'processed_features'
    
    timestamp = Column(TIMESTAMP, primary_key=True)
    symbol = Column(String, primary_key=True)
    price = Column(Float)
    volume = Column(Float)
    rsi = Column(Float, nullable=True)
    macd = Column(Float, nullable=True)
    macds = Column(Float, nullable=True)
    macdh = Column(Float, nullable=True)
    bollinger_upper = Column(Float, nullable=True)
    bollinger_lower = Column(Float, nullable=True)
    vwap = Column(Float, nullable=True)
    news_sentiment = Column(Float, nullable=True)
    
    __table_args__ = (
        {'timescaledb_hypertable': {
            'time_column_name': 'timestamp'
        }}
    )

def setup_database():
    """Initializes the database, creating the hypertable if it doesn't exist."""
    inspector = inspect(engine)
    if not inspector.has_table(ProcessedFeatures.__tablename__):
        logging.info(f"Creating table '{ProcessedFeatures.__tablename__}' with TimescaleDB hypertable.")
        Base.metadata.create_all(engine)
    else:
        logging.info("Table 'processed_features' already exists.")

# --- Kafka Client Initialization ---
try:
    consumer = KafkaConsumer(
        *RAW_TOPICS,
        bootstrap_servers=KAFKA_SERVERS,
        group_id=CONSUMER_GROUP_ID,
        auto_offset_reset='earliest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='1'
    )
except Exception as e:
    logging.critical(f"Failed to connect to Kafka: {e}")
    sys.exit(1)

# --- In-memory state for TA calculations ---
market_data_buffers = {}
BUFFER_SIZE = 200  # Number of data points to keep for TA calculation
LATEST_NEWS_SENTIMENT = {} # Stores latest sentiment per symbol
DB_BATCH = []
DB_BATCH_SIZE = 100

def cleanup():
    """Graceful shutdown for Kafka clients and DB session."""
    logging.info("Shutting down...")
    if consumer:
        consumer.close()
    if producer:
        producer.flush()
        producer.close()
    if db_session:
        db_session.close()
    logging.info("Cleanup complete.")

atexit.register(cleanup)

def process_market_data(msg):
    """Calculates TA indicators and enriches the market data."""
    symbol = msg['symbol']
    
    if symbol not in market_data_buffers:
        market_data_buffers[symbol] = pd.DataFrame(columns=['timestamp', 'price', 'volume'])

    buffer = market_data_buffers[symbol]
    
    new_data = pd.DataFrame([{
        'timestamp': pd.to_datetime(msg['timestamp'], unit='ms'),
        'price': msg['price'],
        'volume': msg['volume']
    }])
    
    buffer = pd.concat([buffer, new_data], ignore_index=True)
    
    # Keep buffer size manageable
    if len(buffer) > BUFFER_SIZE:
        buffer = buffer.iloc[-BUFFER_SIZE:]
    
    market_data_buffers[symbol] = buffer

    # We need enough data to calculate indicators
    if len(buffer) < 20: # A reasonable minimum length
        return None

    # Calculate indicators using pandas-ta
    buffer.ta.rsi(length=14, append=True)
    buffer.ta.macd(fast=12, slow=26, signal=9, append=True)
    buffer.ta.bbands(length=20, append=True)
    buffer.ta.vwap(append=True)

    latest_features = buffer.iloc[-1]
    
    featureset = {
        "timestamp": latest_features['timestamp'].isoformat(),
        "symbol": symbol,
        "price": latest_features['price'],
        "volume": latest_features['volume'],
        "rsi": latest_features.get('RSI_14'),
        "macd": latest_features.get('MACD_12_26_9'),
        "macds": latest_features.get('MACDs_12_26_9'),
        "macdh": latest_features.get('MACDh_12_26_9'),
        "bollinger_upper": latest_features.get('BBU_20_2.0'),
        "bollinger_lower": latest_features.get('BBL_20_2.0'),
        "vwap": latest_features.get('VWAP_D'),
        "news_sentiment": LATEST_NEWS_SENTIMENT.get(symbol, 0.0) # Add latest sentiment
    }

    return featureset


def process_news_data(msg):
    """Performs sentiment analysis on news data."""
    sentiment_analyzer = SentimentIntensityAnalyzer()
    
    title = msg.get('title', '') or ''
    description = msg.get('description', '') or ''
    text_to_analyze = f"{title}. {description}"
    
    sentiment_score = sentiment_analyzer.polarity_scores(text_to_analyze)['compound']
    
    # A simple way to associate news with a symbol, this could be much more sophisticated
    # For now, we'll assume news mentioning 'BTC' or 'Bitcoin' is for 'BTC-USD'.
    if 'btc' in text_to_analyze.lower() or 'bitcoin' in text_to_analyze.lower():
        symbol = 'BTC-USD'
        LATEST_NEWS_SENTIMENT[symbol] = sentiment_score
        logging.info(f"Updated sentiment for {symbol} to {sentiment_score:.2f} based on news: '{title}'")
        # In a real system, you might produce an update or just store it.
        # We will just store it locally for the market data processor to pick up.


def flush_db_batch():
    """Writes the current batch of processed features to TimescaleDB."""
    global DB_BATCH
    if not DB_BATCH:
        return
        
    try:
        db_session.bulk_insert_mappings(ProcessedFeatures, DB_BATCH)
        db_session.commit()
        logging.info(f"Successfully wrote {len(DB_BATCH)} records to TimescaleDB.")
        DB_BATCH = []
    except Exception as e:
        logging.error(f"Error writing batch to DB: {e}")
        db_session.rollback()


def main():
    """Main consumer loop."""
    setup_database()
    logging.info("Data processor started. Consuming from topics: %s", RAW_TOPICS)

    for message in consumer:
        try:
            featureset = None
            if message.topic == 'raw-market-data':
                featureset = process_market_data(message.value)
            elif message.topic == 'raw-news-data':
                process_news_data(message.value)
                # News processing doesn't generate a feature set on its own,
                # it just updates the state for market data events.
            
            if featureset:
                # 1. Produce to Kafka for real-time ML consumption
                producer.send(PROCESSED_TOPIC, value=featureset)
                
                # 2. Add to batch for DB insertion
                db_record = featureset.copy()
                db_record['timestamp'] = datetime.fromisoformat(db_record['timestamp']) # Convert back to datetime
                DB_BATCH.append(db_record)
                
                if len(DB_BATCH) >= DB_BATCH_SIZE:
                    flush_db_batch()
                    
        except Exception as e:
            logging.error(f"Error processing message: {message.value}. Error: {e}", exc_info=True)
    
    # Final flush on exit
    flush_db_batch()


if __name__ == "__main__":
    main()