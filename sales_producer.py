import argparse
import atexit
import json
import logging
import random
import sys
import time
from confluent_kafka import Producer

logging.basicConfig(
    format='%(asctime)s %(levelname)s %(message)s',
    level=logging.INFO,
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler("sales_producer.log"),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger()

SELLERS = ['LNK', 'OMA', 'KC', 'DEN']
           
class ProducerCallback:
    def __init__(self, record, log_success=False):
        self.record = record
        self.log_success = log_success
    def __call__(self, err, msg):
        if err:
            logger.error('Error producing record {}'.format(self.record))
        elif self.log_success:
            logger.info("Produced {} to topic {} partition {} offset {}".format(
                self.record, msg.topic(), msg.partition(), msg.offset()
            ))
            
def main(args):
    logger.info("Starting sales producer")
    conf = {
        'bootstrap.servers': args.bootstrap_servers,
        'linger.ms': 200,
        'client.id': 'sales-1',
        'partitioner': 'murmur2_random'
    }
    
    producer = Producer(conf)
    atexit.register(lambda: producer.flush())
    
    i = 1
    while True:
        is_tenth = i % 10 == 0
        
        sales = {
            'seller': random.choice(SELLERS),
            'amount_usd': random.randrange(100, 1000),
            'sales_ts': int(time.time()*1000)
        }
        producer.produce(
            topic=args.topic,
            value=json.dumps(sales),
            on_delivery=ProducerCallback(sales, log_success=is_tenth)
            )
        if is_tenth:
            producer.poll(1)
            time.sleep(5)
            i = 0
        i += 1
        
if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--bootstrap_servers', default='localhost:9092')  # Fixed: back to 9092 with corrected config
    parser.add_argument('--topic', default='sales-usd')
    args = parser.parse_args()
    main(args)
