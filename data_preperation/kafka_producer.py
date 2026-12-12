import json
import time
from pathlib import Path
from confluent_kafka import Producer, KafkaException

# ==========================================
# 1. KAFKA CONFIGURATION
# ==========================================

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "student_activities"

BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = BASE_DIR / "output" / "simulated_events.jsonl"


MAX_EVENTS = None

EVENT_DELAY = 0.05


# ==========================================
# 2. CREATION OF KAFKA PRODUCER
# ==========================================

producer_config = {
    "bootstrap.servers": KAFKA_SERVER,
    "client.id": "unipulse-student-producer",
    "acks": "all",
    "retries": 5,
    "enable.idempotence": True
}

producer = Producer(producer_config)


# ==========================================
# 3. DELIVERY CALLBACK
# ==========================================

successful_messages = 0
failed_messages = 0


def delivery_report(error, message):
    global successful_messages, failed_messages

    if error is not None:
        failed_messages += 1
        print(f"[ERROR] Message delivery failed: {error}")

    else:
        successful_messages += 1

        if successful_messages % 100 == 0:
            print(
                f"[SUCCESS] Delivered {successful_messages} events "
                f"to topic '{message.topic()}'"
            )


# ==========================================
# 4. SEND EVENT TO KAFKA
# ==========================================

def send_event(event):

    try:
        student_id = str(event.get("id_student", "unknown"))

        message_value = json.dumps(event)

        producer.produce(
            topic=TOPIC_NAME,
            key=student_id,
            value=message_value,
            callback=delivery_report
        )

        producer.poll(0)

    except BufferError:
        producer.poll(1)

        send_event(event)

    except KafkaException as error:
        print(f"[KAFKA ERROR] {error}")
        raise


# ==========================================
# 5. READ AND PUBLISH EVENTS
# ==========================================

def send_events():

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Input file not found: {INPUT_FILE}\n"
            "Please generate simulated_events.jsonl first."
        )

    submitted_events = 0
    skipped_events = 0

    print("=" * 50)
    print("       UNIPULSE KAFKA PRODUCER")
    print("=" * 50)

    print(f"Kafka Server : {KAFKA_SERVER}")
    print(f"Kafka Topic  : {TOPIC_NAME}")
    print(f"Input File   : {INPUT_FILE}")
    print(f"Event Limit  : {MAX_EVENTS}")
    print("=" * 50)

    start_time = time.time()

    try:

        with open(INPUT_FILE, "r", encoding="utf-8") as file:

            for line_number, line in enumerate(file, start=1):

                if (
                    MAX_EVENTS is not None
                    and submitted_events >= MAX_EVENTS
                ):
                    break

                if not line.strip():
                    continue

                try:
                    event = json.loads(line)

                    send_event(event)

                    submitted_events += 1

                    if EVENT_DELAY > 0:
                        time.sleep(EVENT_DELAY)

                except json.JSONDecodeError as error:
                    skipped_events += 1
                    print(
                        f"[WARNING] Invalid JSON at line "
                        f"{line_number}: {error}"
                    )

        print("\nWaiting for Kafka delivery confirmations...")

        remaining = producer.flush(timeout=120)

        elapsed_time = time.time() - start_time

        print("\n" + "=" * 50)
        print("           PRODUCER SUMMARY")
        print("=" * 50)

        print(f"Events submitted : {submitted_events}")
        print(f"Successfully sent: {successful_messages}")
        print(f"Failed deliveries: {failed_messages}")
        print(f"Skipped events   : {skipped_events}")
        print(f"Pending messages : {remaining}")
        print(f"Execution time   : {elapsed_time:.2f} seconds")

        print("=" * 50)

        if remaining > 0 or failed_messages > 0:
            print("[WARNING] Not all messages were delivered.")
        else:
            print("[SUCCESS] All submitted events were delivered!")

    except KeyboardInterrupt:
        print("\n[STOPPED] Producer interrupted by user.")
        producer.flush(timeout=120)

    except Exception as error:
        print(f"\n[ERROR] Producer failed: {error}")
        producer.flush(timeout=120)
        raise

if __name__ == "__main__":
    send_events()
