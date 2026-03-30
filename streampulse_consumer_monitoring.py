"""
StreamPulse Analytics Consumer
Reads user interaction events and produces real-time aggregations.
"""
from confluent_kafka import Consumer, Producer
import json
import time
from collections import defaultdict
from datetime import datetime

KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'streampulse-monitoring-v1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
    'max.poll.interval.ms': 300000,
    'session.timeout.ms': 10000,
}


class AnalyticsConsumer:
    def __init__(self):
        self.consumer = Consumer(KAFKA_CONFIG)
        self.consumer.subscribe(['streaming.user.interactions'])

        # Producer para enviar eventos fallidos al dead letter topic
        self.dl_producer = Producer({'bootstrap.servers': 'localhost:9092'})

        # Agregaciones en tiempo real
        self.window_start = time.time()
        self.window_duration = 10  # ventanas de 10 segundos
        self.current_window = {
            'event_count': 0,
            'unique_users': set(),
            'by_action': defaultdict(int),
            'by_show': defaultdict(int),
            'by_device': defaultdict(int),
            'by_country': defaultdict(int),
        }

        self.total_processed = 0
        self.total_errors = 0

    def process_event(self, event):
        """Process a single event and update aggregations."""
        self.current_window['event_count'] += 1
        self.current_window['unique_users'].add(event.get('user_id'))
        self.current_window['by_action'][event.get('action', 'unknown')] += 1
        self.current_window['by_show'][event.get('show_id', 'unknown')] += 1
        self.current_window['by_device'][event.get('device', 'unknown')] += 1
        self.current_window['by_country'][event.get('country', 'unknown')] += 1

    def emit_window(self):
        """Print the current window aggregations and reset."""
        w = self.current_window
        elapsed = time.time() - self.window_start

        print(f'\n{"="*50}')
        print(f'  WINDOW: {datetime.now().strftime("%H:%M:%S")} '
              f'({elapsed:.0f}s) '
              f'Events: {w["event_count"]}  '
              f'Users: {len(w["unique_users"])}')
        print(f'{"="*50}')

        # Top actions
        top_actions = sorted(w['by_action'].items(),
                           key=lambda x: x[1], reverse=True)[:5]
        print(f'  Actions:   {", ".join(f"{a}:{c}" for a,c in top_actions)}')

        # Top shows
        top_shows = sorted(w['by_show'].items(),
                          key=lambda x: x[1], reverse=True)[:3]
        print(f'  Shows:     {", ".join(f"{s}:{c}" for s,c in top_shows)}')

        # Top devices
        top_devices = sorted(w['by_device'].items(),
                            key=lambda x: x[1], reverse=True)[:3]
        print(f'  Devices:   {", ".join(f"{d}:{c}" for d,c in top_devices)}')

        # Top countries (TAREA COMPLETADA: añadido)
        top_countries = sorted(w['by_country'].items(),
                              key=lambda x: x[1], reverse=True)[:5]
        print(f'  Countries: {", ".join(f"{c}:{n}" for c,n in top_countries)}')

        print(f'{"="*50}')

        # Reset window
        self.window_start = time.time()
        self.current_window = {
            'event_count': 0,
            'unique_users': set(),
            'by_action': defaultdict(int),
            'by_show': defaultdict(int),
            'by_device': defaultdict(int),
            'by_country': defaultdict(int),
        }

    def handle_dead_letter(self, msg, error):
        """Send unprocessable events to dead letter topic. (TAREA COMPLETADA)"""
        dead_event = json.dumps({
            'original_topic': msg.topic(),
            'original_partition': msg.partition(),
            'original_offset': msg.offset(),
            'error': str(error),
            'raw_value': msg.value().decode('utf-8', errors='replace'),
            'timestamp': datetime.utcnow().isoformat() + 'Z',
        })
        self.dl_producer.produce(
            'streaming.user.dead-letter',
            value=dead_event,
        )
        self.dl_producer.flush()
        print(f'  DEAD LETTER: offset={msg.offset()}, error={error}')

    def run(self):
        """Main consumer loop."""
        print('StreamPulse Analytics Consumer starting...')
        print(f'Window size: {self.window_duration} seconds\n')

        batch_count = 0

        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    if time.time() - self.window_start >= self.window_duration:
                        if self.current_window['event_count'] > 0:
                            self.emit_window()
                    continue

                if msg.error():
                    print(f'Consumer error: {msg.error()}')
                    continue

                try:
                    event = json.loads(msg.value().decode('utf-8'))
                    self.process_event(event)
                    self.total_processed += 1
                    batch_count += 1

                except json.JSONDecodeError as e:
                    self.total_errors += 1
                    self.handle_dead_letter(msg, str(e))

                except Exception as e:
                    self.total_errors += 1
                    self.handle_dead_letter(msg, str(e))

                # Commit cada 100 eventos
                if batch_count >= 100:
                    self.consumer.commit(asynchronous=False)
                    batch_count = 0

                # Emitir ventana según el schedule
                if time.time() - self.window_start >= self.window_duration:
                    self.emit_window()

        except KeyboardInterrupt:
            print(f'\n\nShutting down...')
            print(f'Total processed: {self.total_processed}')
            print(f'Total errors: {self.total_errors}')

        finally:
            self.consumer.commit(asynchronous=False)
            self.consumer.close()


if __name__ == '__main__':
    consumer = AnalyticsConsumer()
    consumer.run()