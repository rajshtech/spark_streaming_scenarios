from kafka import KafkaProducer
import json
import time
from datetime import datetime
import random

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def generate_sample_data():
    """Generate sample user activity data"""
    users = ['user1', 'user2', 'user3', 'user4', 'user5']
    actions = ['click', 'view', 'purchase', 'add_to_cart', 'search']
    products = ['laptop', 'phone', 'tablet', 'headphones', 'camera']
    
    return {
        'timestamp': datetime.now().isoformat(),
        'user_id': random.choice(users),
        'action': random.choice(actions),
        'product': random.choice(products),
        'price': round(random.uniform(10, 1000), 2),
        'quantity': random.randint(1, 5)
    }

def produce_messages(topic='user-activity', num_messages=20):
    """Produce sample messages to Kafka topic"""
    print(f"Starting to produce {num_messages} messages to topic '{topic}'...")
    
    for i in range(num_messages):
        data = generate_sample_data()
        producer.send(topic, value=data)
        print(f"Sent message {i+1}: {data}")
        time.sleep(1)  # Send one message per second
    
    producer.flush()
    print(f"\nSuccessfully produced {num_messages} messages!")

if __name__ == "__main__":
    produce_messages(topic='user-activity', num_messages=20)
