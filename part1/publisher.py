import requests, json, time
from google.cloud import pubsub_v1

DOTTIE_VEHICLE_IDS = [
    2902,2914,2917,2921,2927,2932,2934,2936,2938,3003,3004,3005,3006,3009,3019,3023,3025,3029,3030,3032,3037,3039,3041,
    3042,3045,3051,3052,3053,3107,3110,3111,3114,3118,3119,3121,3125,3126,3129,3132,3134,3141,3143,3145,3151,3153,3154,
    3159,3163,3169,3206,3213,3215,3220,3221,3222,3224,3226,3227,3231,3240,3242,3263,3264,3267,3307,3309,3311,3312,3314,
    3315,3319,3320,3323,3327,3328,3404,3406,3411,3415,3417,3419,3421,3501,3508,3509,3511,3514,3516,3518,3524,3529,3533,
    3537,3539,3542,3544,3551,3555,3556,3557,3562,3563,3565,3569,3571,3574,3575,3576,3577,3602,3603,3604,3608,3609,3611,
    3614,3615,3618,3619,3621,3631,3634,3635,3638,3643,3644,3645,3646,3648,3703,3704,3715,3718,3721,3722,3723,3724,3725,
    3728,3729,3734,3736,3737,3739,3743,3745,3746,3749,3757,3801,3901,3902,3908,3911,3912,3917,3928,3929,3935,3936,3938,
    3946,3952,3954,3956,3958,3961,3963,4001,4003,4005,4011,4017,4019,4020,4021,4022,4024,4028,4029,4030,4031,4035,4045,
    4047,4050,4051,4053,4056,4057,4058,4064,4066,4067,4204,4206,4214,4215,4216,4217,4219,4220,4222,4226,4227,4229,4230,
    4233,4236,4237,4302,4504,4508,4510,4513,4516,4517,4519,4522,4528,4530,18724300
]
failed_ids        = []

# ── Configuration ────────────────────────────────────────────────────────────
PROJECT_ID    = 'de-pubsub-lab-493102'   # ← replace
TOPIC_ID      = 'bc_topic'

# Batch settings: send a batch when it hits 200 messages OR 0.05s, whichever first
batch_settings = pubsub_v1.types.BatchSettings(
    max_messages=200,
    max_latency=0.05,
)
publisher  = pubsub_v1.PublisherClient(batch_settings=batch_settings)
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

futures = []
start   = time.time()
count = 0

for i, vid in enumerate(DOTTIE_VEHICLE_IDS):
    url = f'https://busdata.cs.pdx.edu/api/getBreadCrumbs?vehicle_id={vid}'
    try:
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        data    = resp.json()
        records = data if isinstance(data, list) else data.get('results', data)

        for record in records:
            message_bytes = json.dumps(record).encode('utf-8')
            future = publisher.publish(topic_path, message_bytes)
            futures.append(future)

            count += 1

            if count % 10000 == 0:
                print(f'  Queued {count} messages...')

    except Exception as e:
        failed_ids.append(vid)

    time.sleep(0.1)   # be polite to the server

# Wait for all publishes to finish
errors = 0
for future in futures:
    try:
        future.result()
    except Exception as e:
        errors += 1
        print(f'  Publish error: {e}')


num_breadcrumbs = count - errors

# Send one sentinel message
sentinel_payload = json.dumps({
    "sentinel": True,
    "message": "publishing complete",
    "date": int(time.time()),
    "msg_count": int(num_breadcrumbs)
}).encode("utf-8")
sentinel_future = publisher.publish(
    topic_path,
    sentinel_payload,
    message_type="sentinel"
)
sentinel_future.result()

end_ts = time.time()

received_ids_count = len(DOTTIE_VEHICLE_IDS) - len(failed_ids)
elapsed = time.time() - start
throughput = num_breadcrumbs / elapsed if elapsed > 0 else 0


print(f'\n--- Publisher Summary ---')
print(f'BEGIN_TIMESTAMP     : {int(start)}')
print(f'NUM_VEHICLES        : {received_ids_count}')
print(f'NUM_BREADCRUMBS     : {num_breadcrumbs}')
print(f'WALLTIME            : {elapsed:.2f} s')
print(f'THROUGHPUT          : {throughput:.1f} msg/s')
print(f'END_TIMESTAMP       : {int(end_ts)}')