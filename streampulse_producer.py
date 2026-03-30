"""
StreamPulse Event Producer
Simulates realistic user interaction events.
"""
from confluent_kafka import Producer
import json
import time
import random
import uuid
from datetime import datetime

# ============================================
# CONFIGURATION
# ============================================
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'streampulse-simulator',
    'acks': 'all',
    'retries': 5,
    'retry.backoff.ms': 100,
    'linger.ms': 20,
    'batch.size': 32768,
    'compression.type': 'snappy',
    'enable.idempotence': True,
}

# ============================================
# EVENT GENERATORS
# ============================================
USERS = [f'user-{str(i).zfill(4)}' for i in range(1, 101)]
SHOWS = ['show-alpha', 'show-beta', 'show-gamma', 'show-delta', 'show-epsilon']
EPISODES = {show: [f'{show}-ep-{i}' for i in range(1, 13)] for show in SHOWS}
DEVICES = ['web', 'mobile-ios', 'mobile-android', 'smart-tv', 'tablet']
COUNTRIES = ['US', 'GB', 'DE', 'FR', 'JP', 'BR', 'IN', 'CA', 'AU', 'MX']


def generate_interaction_event():
    """Generate a user interaction event."""
    user = random.choice(USERS)
    show = random.choice(SHOWS)
    episode = random.choice(EPISODES[show])

    actions = ['play'] * 40 + ['pause'] * 15 + ['complete'] * 20 + \
              ['skip'] * 10 + ['like'] * 10 + ['share'] * 5

    return {
        'event_id': str(uuid.uuid4()),
        'user_id': user,
        'action': random.choice(actions),
        'content_id': episode,
        'show_id': show,
        'device': random.choice(DEVICES),
        'country': random.choice(COUNTRIES),
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'duration_seconds': random.randint(0, 3600) if random.random() > 0.3 else 0,
        'session_id': f'session-{user}-{random.randint(1, 5)}',
    }


def generate_page_view_event():
    """Generate a page view event."""
    user = random.choice(USERS)
    pages = ['/home', '/browse', '/search', '/show-detail',
             '/my-list', '/settings', '/profile', '/plans']

    return {
        'event_id': str(uuid.uuid4()),
        'user_id': user,
        'page': random.choice(pages),
        'referrer': random.choice(['/home', '/search', 'external', 'direct']),
        'device': random.choice(DEVICES),
        'country': random.choice(COUNTRIES),
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'session_id': f'session-{user}-{random.randint(1, 5)}',
        'duration_seconds': random.randint(1, 300),
    }


def generate_transaction_event():
    """Generate a payment transaction event."""
    user = random.choice(USERS)
    plans = [
        {'plan': 'basic', 'amount': 8.99},
        {'plan': 'standard', 'amount': 13.99},
        {'plan': 'premium', 'amount': 17.99},
    ]
    plan = random.choice(plans)

    return {
        'event_id': str(uuid.uuid4()),
        'user_id': user,
        'order_id': f'order-{uuid.uuid4().hex[:8]}',
        'transaction_type': random.choice(['subscription', 'renewal', 'upgrade', 'refund']),
        'plan': plan['plan'],
        'amount': plan['amount'],
        'currency': 'USD',
        'payment_method': random.choice(['credit_card', 'paypal', 'apple_pay', 'google_pay']),
        'country': random.choice(COUNTRIES),
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'status': random.choices(['success', 'failed', 'pending'],
                                  weights=[85, 10, 5])[0],
    }


# ============================================
# PRODUCER WITH METRICS
# ============================================
class StreamPulseProducer:
    def __init__(self):
        self.producer = Producer(KAFKA_CONFIG)
        self.metrics = {
            'sent': 0,
            'failed': 0,
            'by_topic': {},
            'by_partition': {},
        }

    def _on_delivery(self, err, msg):
        """Delivery callback with metrics tracking."""
        if err:
            self.metrics['failed'] += 1
            print(f'DELIVERY FAILED: {err}')
        else:
            self.metrics['sent'] += 1
            topic = msg.topic()
            partition = msg.partition()
            self.metrics['by_topic'][topic] = \
                self.metrics['by_topic'].get(topic, 0) + 1
            self.metrics['by_partition'][f'{topic}-{partition}'] = \
                self.metrics['by_partition'].get(f'{topic}-{partition}', 0) + 1

    def publish(self, topic, key, event):
        """Publish an event to a topic."""
        try:
            self.producer.produce(
                topic=topic,
                key=key,
                value=json.dumps(event),
                callback=self._on_delivery,
            )
        except BufferError:
            self.producer.flush()
            self.producer.produce(
                topic=topic,
                key=key,
                value=json.dumps(event),
                callback=self._on_delivery,
            )
        self.producer.poll(0)

    def flush(self):
        self.producer.flush()

    def print_metrics(self):
        print('\n--- Producer Metrics ---')
        print(f"Sent: {self.metrics['sent']}")
        print(f"Failed: {self.metrics['failed']}")
        print(f"\nBy topic:")
        for topic, count in sorted(self.metrics['by_topic'].items()):
            print(f"  {topic}: {count}")
        print(f"\nBy partition:")
        for part, count in sorted(self.metrics['by_partition'].items()):
            print(f"  {part}: {count}")


# ============================================
# MAIN: Simulate Event Stream
# ============================================
def main():
    producer = StreamPulseProducer()

    EVENTS_PER_SECOND = 100
    DURATION_SECONDS = 60  # 1 minuto

    print(f'Producing {EVENTS_PER_SECOND} events/sec for {DURATION_SECONDS}s...\n')

    start = time.time()
    total_produced = 0

    while time.time() - start < DURATION_SECONDS:
        batch_start = time.time()

        for _ in range(EVENTS_PER_SECOND):
            rand = random.random()

            if rand < 0.70:
                event = generate_interaction_event()
                producer.publish(
                    'streaming.user.interactions',
                    event['user_id'],
                    event
                )
            elif rand < 0.90:
                event = generate_page_view_event()
                if event:
                    producer.publish(
                        'streaming.user.page-views',
                        event.get('user_id', ''),
                        event
                    )
            else:
                event = generate_transaction_event()
                if event:
                    producer.publish(
                        'payments.transaction.events',
                        event.get('order_id', event.get('user_id', '')),
                        event
                    )

            total_produced += 1

        elapsed = time.time() - batch_start
        if elapsed < 1.0:
            time.sleep(1.0 - elapsed)

        if int(time.time() - start) % 10 == 0:
            print(f'  [{int(time.time()-start)}s] Produced: {total_produced}')

    producer.flush()
    producer.print_metrics()
    print(f'\nTotal time: {time.time() - start:.1f}s')
    print(f'Total events: {total_produced}')


if __name__ == '__main__':
    main()