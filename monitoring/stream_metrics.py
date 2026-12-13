import json
import time

from monitoring.metrics import client, METRICS_KEY


def report_stream_progress(progress):

    input_rows = int(progress.get("numInputRows", 0))
    stream_eps = float(progress.get("processedRowsPerSecond", 0))

    lag = 0
    lag_available = False

    for source in progress.get("sources", []):

        latest = source.get("latestOffset")
        end = source.get("endOffset")

        if not latest or not end:
            continue

        if isinstance(latest, str):
            latest = json.loads(latest)

        if isinstance(end, str):
            end = json.loads(end)

        if not isinstance(latest, dict) or not isinstance(end, dict):
            continue

        for topic, partitions in latest.items():
            for partition, offset in partitions.items():

                processed = end.get(topic, {}).get(partition)

                if processed is not None:
                    lag += max(0, int(offset) - int(processed))
                    lag_available = True

    metrics = {
        "stream_eps": round(stream_eps, 2),
        "stream_updated_at": time.time()
    }

    if lag_available:
        metrics["lag"] = lag

    pipe = client.pipeline()
    pipe.hset(METRICS_KEY, mapping=metrics)
    pipe.execute()

    print("STREAM TELEMETRY:", metrics, flush=True)
