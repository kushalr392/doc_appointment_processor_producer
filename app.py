import json
import os
import time
from datetime import datetime, timedelta
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

# Configuration from environment variables
BOOTSTRAP_SERVERS = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")
SASL_USERNAME = os.environ.get("SASL_USERNAME", "")
SASL_PASSWORD = os.environ.get("SASL_PASSWORD", "")
INPUT_TOPIC = os.environ.get("INPUT_TOPIC", "appointment_events")
OUTPUT_TOPIC = os.environ.get("OUTPUT_TOPIC", "doctor_summary")
GROUP_ID = os.environ.get("GROUP_ID", "appointment_consumer_group")
SECURITY_PROTOCOL = os.environ.get("SECURITY_PROTOCOL", "SASL_PLAINTEXT")
SASL_MECHANISM = os.environ.get("SASL_MECHANISM", "SCRAM-SHA-512")
RETRY_COUNT = int(os.environ.get("RETRY_COUNT", 3))
RETRY_BACKOFF_SEC = int(os.environ.get("RETRY_BACKOFF_SEC", 5))
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "appointment_events_dlq")


def create_consumer():
    """Creates a Kafka consumer with SASL configuration and retry logic."""
    for attempt in range(RETRY_COUNT):
        try:
            consumer = KafkaConsumer(
                INPUT_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                sasl_plain_username=SASL_USERNAME,
                sasl_plain_password=SASL_PASSWORD,
                security_protocol=SECURITY_PROTOCOL,
                sasl_mechanism=SASL_MECHANISM,
                auto_offset_reset='latest',  # or 'earliest'
                enable_auto_commit=True,
                group_id=GROUP_ID,
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            return consumer
        except KafkaError as e:
            print(f"Attempt {attempt + 1} to create consumer failed: {e}")
            if attempt < RETRY_COUNT - 1:
                time.sleep(RETRY_BACKOFF_SEC)
            else:
                print("Max retries reached. Unable to create consumer.")
                raise
    return None


def create_producer():
    """Creates a Kafka producer with SASL configuration and retry logic."""
    for attempt in range(RETRY_COUNT):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                sasl_plain_username=SASL_USERNAME,
                sasl_plain_password=SASL_PASSWORD,
                security_protocol=SECURITY_PROTOCOL,
                sasl_mechanism=SASL_MECHANISM,
                value_serializer=lambda x: json.dumps(x).encode('utf-8')
            )
            return producer
        except KafkaError as e:
            print(f"Attempt {attempt + 1} to create producer failed: {e}")
            if attempt < RETRY_COUNT - 1:
                time.sleep(RETRY_BACKOFF_SEC)
            else:
                print("Max retries reached. Unable to create producer.")
                raise
    return None


def send_to_dlq(producer, message):
    """Sends a message to the dead-letter queue."""
    try:
        producer.send(DLQ_TOPIC, value=message)
        producer.flush()
        print(f"Sent message to DLQ: {message}")
    except KafkaError as e:
        print(f"Failed to send message to DLQ: {e}")


def main():
    """Main function to consume appointment events, process them, and send summaries."""
    consumer = create_consumer()
    producer = create_producer()

    if not consumer or not producer:
        print("Failed to initialize consumer or producer. Exiting.")
        return

    doctor_workload = {}  # {doctor_id: {hours_booked: float, appointments: [datetime]}}
    cancellations_last_minute = 0
    last_summary_time = datetime.now()

    try:
        while True:
            msg_pack = consumer.poll(timeout_ms=1000)
            if msg_pack:
                for topic_partition, messages in msg_pack.items():
                    for message in messages:
                        try:
                            event = message.value
                            print(f"Received event: {event}")

                            if event['event_type'] == 'appointment_created':
                                doctor_id = event['doctor_id']
                                scheduled_time = datetime.fromisoformat(event['scheduled_time'].replace('Z', '+00:00')) # handle Z
                                appointment_duration_hours = 1  # Assuming 1-hour appointments
                                if doctor_id not in doctor_workload:
                                    doctor_workload[doctor_id] = {'hours_booked': 0, 'appointments': []}

                                doctor_workload[doctor_id]['hours_booked'] += appointment_duration_hours
                                doctor_workload[doctor_id]['appointments'].append(scheduled_time)

                            elif event['event_type'] == 'appointment_cancelled':
                                cancellations_last_minute += 1
                                # remove appointment
                                appointment_id = event['appointment_id']
                                cancellation_time = datetime.fromisoformat(event['cancellation_time'].replace('Z', '+00:00'))
                                for doctor_id, workload in doctor_workload.items():
                                    original_length = len(workload['appointments'])
                                    workload['appointments'] = [
                                        appt for appt in workload['appointments']
                                        if (appt - cancellation_time).total_seconds() > 60 or # within 60 seconds is considered cancellation
                                           (appt - cancellation_time).total_seconds() < -60
                                    ]
                                    if len(workload['appointments']) < original_length:
                                        doctor_workload[doctor_id]['hours_booked'] = len(workload['appointments']) # recalculate workload
                                        break # assume appointment_id is globally unique

                            else:
                                print(f"Unknown event type: {event['event_type']}")

                        except Exception as e:
                            print(f"Error processing message: {e}")
                            send_to_dlq(producer, message.value)  # Send raw message
            else:
                print("No message received")

            # Send summary every 10 seconds
            if datetime.now() - last_summary_time >= timedelta(seconds=10):
                last_summary_time = datetime.now()

                # Top 3 busiest doctors
                sorted_doctors = sorted(doctor_workload.items(), key=lambda item: item[1]['hours_booked'], reverse=True)
                top_3_doctors = [(doctor_id, workload['hours_booked']) for doctor_id, workload in sorted_doctors[:3]]

                # Idle doctors
                idle_doctors = [doctor_id for doctor_id, workload in doctor_workload.items() if workload['hours_booked'] == 0]

                # Prepare summary
                summary = {
                    'top_3_doctors': top_3_doctors,
                    'idle_doctors': idle_doctors,
                    'total_cancellations_last_minute': cancellations_last_minute
                }

                try:
                    producer.send(OUTPUT_TOPIC, value=summary)
                    producer.flush()
                    print(f"Sent summary: {summary}")
                except KafkaError as e:
                    print(f"Failed to send summary: {e}")

                cancellations_last_minute = 0  # Reset counter

    except KeyboardInterrupt:
        print("Stopping consumer.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
