import os
import json
import time
import gzip
from google.cloud import pubsub_v1

# ── Configuration ────────────────────────────────────────────────────────────
PROJECT_ID = 'de-pubsub-lab-493102'
SUBSCRIPTION_ID = 'backup_sub'
OUTPUT_DIR = '..'  # current directory

subscriber = pubsub_v1.SubscriberClient()
sub_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)

# ── Daily state ──────────────────────────────────────────────────────────────
first_breadcrumb_received_ts = None
total_breadcrumbs = 0
vehicle_ids = set()

current_date_str = None
current_filename = None
current_file = None


def reset_daily_stats():
    global first_breadcrumb_received_ts
    global total_breadcrumbs
    global vehicle_ids
    global current_date_str
    global current_filename
    global current_file

    first_breadcrumb_received_ts = None
    total_breadcrumbs = 0
    vehicle_ids = set()

    current_date_str = None
    current_filename = None
    current_file = None


def open_backup_file_if_needed():
    global current_date_str, current_filename, current_file

    if current_file is not None:
        return

    current_date_str = time.strftime("%Y%m%d", time.localtime())

    current_filename = os.path.join(OUTPUT_DIR, f"breadcrumbs_{current_date_str}.log")
    current_file = open(current_filename, "a", encoding="utf-8")


def close_file_if_open():
    global current_file
    if current_file is not None:
        current_file.close()
        current_file = None


def compress_file(filename):
    gz_filename = filename + ".gz"

    with open(filename, "rb") as src, gzip.open(gz_filename, "wb") as dst:
        while True:
            chunk = src.read(1024 * 1024)
            if not chunk:
                break
            dst.write(chunk)

    return gz_filename


def log_daily_stats(compress_ts, file_size_bytes):
    if first_breadcrumb_received_ts is None:
        elapsed = 0.0
        throughput = 0.0
    else:
        elapsed = compress_ts - first_breadcrumb_received_ts
        throughput = total_breadcrumbs / elapsed if elapsed > 0 else 0.0

    print("\n--- Daily Backup Summary ---")
    print(f"BEGIN_TIMESTAMP     : {int(first_breadcrumb_received_ts)}")
    print(f"NUM_BREADCRUMBS     : {total_breadcrumbs}")
    print(f"DATASIZE            : {file_size_bytes} bytes")
    print(f"NUM_VEHICLES        : {len(vehicle_ids)}")
    print(f"END_TIMESTAMP       : {int(compress_ts)}")
    print(f"WALLTIME            : {elapsed:.2f}s")
    print(f"THROUGHPUT          : {throughput:.1f} breadcrumbs/s")


def is_sentinel(payload):
    return isinstance(payload, dict) and payload.get("sentinel") is True


def callback(message):
    global first_breadcrumb_received_ts
    global total_breadcrumbs

    try:
        payload = json.loads(message.data.decode("utf-8"))

        # ── Sentinel ─────────────────────────────────────────────────────────
        if is_sentinel(payload):
            if total_breadcrumbs < payload.get("msg_count"):
                message.nack()
                return
            else:
                message.ack()

                # close current backup file
                close_file_if_open()

                file_size_bytes = 0
                compress_ts = time.time()

                if current_filename is not None and os.path.exists(current_filename):
                    file_size_bytes = os.path.getsize(current_filename)
                    compress_file(current_filename)

                log_daily_stats(compress_ts, file_size_bytes)
                reset_daily_stats()
                return

        # ── Normal breadcrumb ───────────────────────────────────────────────
        if first_breadcrumb_received_ts is None:
            first_breadcrumb_received_ts = time.time()

        open_backup_file_if_needed()

        line = json.dumps(payload)
        current_file.write(line + "\n")

        total_breadcrumbs += 1

        vehicle_id = payload.get("VEHICLE_ID")
        if vehicle_id is not None:
            vehicle_ids.add(vehicle_id)

        message.ack()

        if total_breadcrumbs % 10000 == 0:
            print(f'  Received {total_breadcrumbs} messages so far...')

    except Exception as e:
        print(f"Error processing message: {e}")
        message.nack()


print(f"Listening continuously on subscription: {SUBSCRIPTION_ID}")

streaming_pull = subscriber.subscribe(sub_path, callback=callback)

try:
    streaming_pull.result()
except KeyboardInterrupt:
    print("Stopping backup subscriber...")
    close_file_if_open()
    streaming_pull.cancel()