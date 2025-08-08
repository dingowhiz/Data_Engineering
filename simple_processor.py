#!/usr/bin/env python3
"""
Simple Kafka-to-Kafka processor to demonstrate data flow from sales-usd to sales-euros
This reads from sales-usd topic, converts USD to EUR, and writes to sales-euros topic
"""

import json
import time
import logging
from confluent_kafka import Consumer, Producer
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def create_consumer():
    """Create Kafka consumer for sales-usd topic"""
    consumer_config = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': f'sales-processor-group-{int(time.time())}',  # Use unique group ID
        'auto.offset.reset': 'latest',  # Start from latest messages
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 1000,
    }
    consumer = Consumer(consumer_config)
    consumer.subscribe(['sales-usd'])
    return consumer

def create_producer():
    """Create Kafka producer for sales-euros topic"""
    producer_config = {
        'bootstrap.servers': 'localhost:9092',
        'client.id': 'sales-processor-producer'
    }
    return Producer(producer_config)

def convert_usd_to_eur(amount_usd, exchange_rate=0.85):
    """Convert USD amount to EUR"""
    return round(amount_usd * exchange_rate, 2)

def process_message(producer, msg):
    """Process a single message: convert USD to EUR and send to sales-euros topic"""
    try:
        # Parse the JSON message
        data = json.loads(msg.value().decode('utf-8'))
        
        # Extract USD amount
        amount_usd = data.get('amount_usd', 0)
        seller = data.get('seller', 'UNKNOWN')
        sales_ts = data.get('sales_ts', int(time.time() * 1000))
        
        # Convert to EUR
        amount_eur = convert_usd_to_eur(amount_usd)
        
        # Create new message for EUR topic
        eur_message = {
            'seller_id': seller,
            'amount_eur': amount_eur,
            'amount_usd': amount_usd,  # Keep original for reference
            'exchange_rate': 0.85,
            'processed_ts': int(time.time() * 1000),
            'original_ts': sales_ts
        }
        
        # Send to sales-euros topic
        producer.produce(
            'sales-euros',
            key=seller,
            value=json.dumps(eur_message),
            callback=lambda err, msg: logger.info(
                f"✅ Processed: {seller} ${amount_usd} -> €{amount_eur}" if not err 
                else f"❌ Failed: {err}"
            )
        )
        
        # Flush to ensure delivery
        producer.flush()
        
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse JSON: {e}")
    except Exception as e:
        logger.error(f"Error processing message: {e}")

def main():
    """Main processing loop"""
    logger.info("🚀 Starting Kafka USD->EUR processor...")
    
    consumer = create_consumer()
    producer = create_producer()
    
    try:
        logger.info("📊 Waiting for messages from sales-usd topic...")
        
        while True:
            # Poll for messages
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
                
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            
            # Process the message
            process_message(producer, msg)
            
    except KeyboardInterrupt:
        logger.info("🛑 Shutting down processor...")
        
    finally:
        consumer.close()
        producer.flush()
        logger.info("✅ Processor stopped")

if __name__ == '__main__':
    main()
