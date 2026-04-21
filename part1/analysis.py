import json
import time
from google.cloud import pubsub_v1

# ── Configuration ────────────────────────────────────────────────────────────
PROJECT_ID = 'de-pubsub-lab-493102'
SUBSCRIPTION_ID = 'analysis_sub'

subscriber = pubsub_v1.SubscriberClient()
sub_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)

# ── Daily statistics ─────────────────────────────────────────────────────────
first_breadcrumb_received_ts = None   # wall-clock time when first breadcrumb arrives
vehicle_ids = set()
trip_ids = set()
total_breadcrumbs = 0
earliest_breadcrumb_ts = None         # derived from OPD_DATE + ACT_TIME
latest_breadcrumb_ts = None           # derived from OPD_DATE + ACT_TIME


def reset_daily_stats():
    global first_breadcrumb_received_ts
    global vehicle_ids, trip_ids, total_breadcrumbs
    global earliest_breadcrumb_ts, latest_breadcrumb_ts

    first_breadcrumb_received_ts = None
    vehicle_ids = set()
    trip_ids = set()
    total_breadcrumbs = 0
    earliest_breadcrumb_ts = None
    latest_breadcrumb_ts = None


def format_ts(ts):
    if ts is None:
        return "None"
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def parse_breadcrumb_timestamp(opd_date, act_time):
    """
    Convert:
      OPD_DATE = '20DEC2022:00:00:00'
      ACT_TIME = 52650
    into a Unix timestamp.
    """
    try:
        date_part = opd_date.split(":")[0]   # '20DEC2022'
        base_struct = time.strptime(date_part, "%d%b%Y")
        base_ts = time.mktime(base_struct)   # local timestamp at 00:00:00
        return base_ts + int(act_time)
    except Exception:
        return None


def log_daily_stats(sentinel_received_ts):
    if first_breadcrumb_received_ts is None:
        elapsed = 0.0
        throughput = 0.0
    else:
        elapsed = sentinel_received_ts - first_breadcrumb_received_ts
        throughput = total_breadcrumbs / elapsed if elapsed > 0 else 0.0

    print("\n--- Daily Analysis Summary ---")
    print(f"BEGIN_TIMESTAMP     : {int(first_breadcrumb_received_ts)}")
    print(f"NUM_VEHICLES        : {len(vehicle_ids)}")
    print(f"MIN_BC_TIMESTAMP    : {int(earliest_breadcrumb_ts)}")
    print(f"MAX_BC_TIMESTAMP    : {int(latest_breadcrumb_ts)}")
    print(f"NUM_TRIPS           : {len(trip_ids)}")
    print(f"NUM_BREADCRUMBS     : {total_breadcrumbs}")
    print(f"END_TIMESTAMP       : {int(sentinel_received_ts)}")
    print(f"WALLTIME            : {elapsed:.2f}s")
    print(f"THROUGHPUT          : {throughput:.1f} breadcrumbs/s")


def callback(message):
    global first_breadcrumb_received_ts
    global total_breadcrumbs
    global earliest_breadcrumb_ts, latest_breadcrumb_ts

    try:
        payload = json.loads(message.data.decode("utf-8"))

        # Sentinel message
        if isinstance(payload, dict) and payload.get("sentinel") is True:
            if total_breadcrumbs < payload.get("msg_count"):
                message.nack()
                return
            else:
                print(f"Received sentinel at count={total_breadcrumbs}")
                sentinel_received_ts = time.time()
                message.ack()

                log_daily_stats(sentinel_received_ts)
                reset_daily_stats()
                return

        # Normal breadcrumb
        if first_breadcrumb_received_ts is None:
            first_breadcrumb_received_ts = time.time()

        total_breadcrumbs += 1

        vehicle_id = payload.get("VEHICLE_ID")
        if vehicle_id is not None:
            vehicle_ids.add(vehicle_id)

        trip_id = payload.get("EVENT_NO_TRIP")
        if trip_id is not None:
            trip_ids.add(trip_id)

        breadcrumb_ts = parse_breadcrumb_timestamp(
            payload.get("OPD_DATE"),
            payload.get("ACT_TIME")
        )

        if breadcrumb_ts is not None:
            if earliest_breadcrumb_ts is None or breadcrumb_ts < earliest_breadcrumb_ts:
                earliest_breadcrumb_ts = breadcrumb_ts
            if latest_breadcrumb_ts is None or breadcrumb_ts > latest_breadcrumb_ts:
                latest_breadcrumb_ts = breadcrumb_ts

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
    print("Stopping subscriber...")
    streaming_pull.cancel()