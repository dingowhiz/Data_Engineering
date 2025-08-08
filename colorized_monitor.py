#!/usr/bin/env python3
"""
Colorized Data Flow Monitor
Shows producer (USD) and processor (EUR) data flows in different colors
"""

import time
import json
import threading
from confluent_kafka import Consumer
from datetime import datetime
import os

# ANSI color codes
class Colors:
    # Producer colors (USD data)
    PRODUCER_HEADER = '\033[94m'      # Blue
    PRODUCER_DATA = '\033[96m'        # Cyan
    
    # Processor colors (EUR data)  
    PROCESSOR_HEADER = '\033[92m'     # Green
    PROCESSOR_DATA = '\033[93m'       # Yellow
    
    # General colors
    HEADER = '\033[95m'               # Magenta
    WARNING = '\033[91m'              # Red
    RESET = '\033[0m'                 # Reset
    BOLD = '\033[1m'                  # Bold

def clear_screen():
    """Clear the terminal screen"""
    os.system('cls' if os.name == 'nt' else 'clear')

def create_consumer(topic, group_id):
    """Create a Kafka consumer for the specified topic"""
    consumer_config = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': group_id,
        'auto.offset.reset': 'latest',
        'enable.auto.commit': True,
    }
    consumer = Consumer(consumer_config)
    consumer.subscribe([topic])
    return consumer

def format_timestamp(ts_ms):
    """Format timestamp in readable format"""
    return datetime.fromtimestamp(ts_ms / 1000).strftime('%H:%M:%S')

def monitor_producer_data():
    """Monitor USD data from sales-usd topic"""
    consumer = create_consumer('sales-usd', 'monitor-usd-group')
    
    print(f"{Colors.PRODUCER_HEADER}{Colors.BOLD}🔵 PRODUCER (USD) MONITOR STARTED{Colors.RESET}")
    
    while True:
        try:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
                
            if msg.error():
                continue
                
            # Parse message
            data = json.loads(msg.value().decode('utf-8'))
            seller = data.get('seller', 'N/A')
            amount_usd = data.get('amount_usd', 0)
            sales_ts = data.get('sales_ts', 0)
            
            # Display with producer colors
            timestamp = format_timestamp(sales_ts)
            print(f"{Colors.PRODUCER_DATA}📊 USD: {seller} -> ${amount_usd} at {timestamp}{Colors.RESET}")
            
        except json.JSONDecodeError:
            continue
        except Exception as e:
            print(f"{Colors.WARNING}Producer monitor error: {e}{Colors.RESET}")

def monitor_processor_data():
    """Monitor EUR data from sales-euros topic"""
    consumer = create_consumer('sales-euros', 'monitor-eur-group')
    
    print(f"{Colors.PROCESSOR_HEADER}{Colors.BOLD}🟢 PROCESSOR (EUR) MONITOR STARTED{Colors.RESET}")
    
    while True:
        try:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
                
            if msg.error():
                continue
                
            # Parse message
            data = json.loads(msg.value().decode('utf-8'))
            seller_id = data.get('seller_id', 'N/A')
            amount_eur = data.get('amount_eur', 0)
            amount_usd = data.get('amount_usd', 0)
            exchange_rate = data.get('exchange_rate', 0.85)
            processed_ts = data.get('processed_ts', 0)
            
            # Display with processor colors
            timestamp = format_timestamp(processed_ts)
            print(f"{Colors.PROCESSOR_DATA}💶 EUR: {seller_id} -> €{amount_eur} (from ${amount_usd} @ {exchange_rate}) at {timestamp}{Colors.RESET}")
            
        except json.JSONDecodeError:
            continue
        except Exception as e:
            print(f"{Colors.WARNING}Processor monitor error: {e}{Colors.RESET}")

def display_header():
    """Display the monitoring header"""
    clear_screen()
    print(f"{Colors.HEADER}{Colors.BOLD}")
    print("=" * 80)
    print("🚀 KAFKA DATA FLOW MONITOR - REAL-TIME VISUALIZATION")
    print("=" * 80)
    print(f"{Colors.RESET}")
    print(f"{Colors.PRODUCER_HEADER}🔵 BLUE/CYAN: Producer Data (USD) from sales-usd topic{Colors.RESET}")
    print(f"{Colors.PROCESSOR_HEADER}🟢 GREEN/YELLOW: Processor Data (EUR) from sales-euros topic{Colors.RESET}")
    print(f"{Colors.WARNING}🔴 RED: Errors or warnings{Colors.RESET}")
    print("-" * 80)
    print(f"{Colors.HEADER}Press Ctrl+C to stop monitoring{Colors.RESET}")
    print("-" * 80)

def main():
    """Main function to start monitoring both data flows"""
    try:
        display_header()
        
        # Start monitoring threads
        producer_thread = threading.Thread(target=monitor_producer_data, daemon=True)
        processor_thread = threading.Thread(target=monitor_processor_data, daemon=True)
        
        producer_thread.start()
        processor_thread.start()
        
        # Keep main thread alive
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print(f"\n{Colors.WARNING}🛑 Monitoring stopped by user{Colors.RESET}")
    except Exception as e:
        print(f"\n{Colors.WARNING}❌ Error: {e}{Colors.RESET}")

if __name__ == '__main__':
    main()
