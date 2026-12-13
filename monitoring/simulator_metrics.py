import time
from monitoring.metrics import client, METRICS_KEY


class SimulatorMetrics:

    def __init__(self):
        self.last_delivered = 0
        self.last_time = time.monotonic()

    def report(self, delivered, stopped=False):

        now = time.monotonic()
        elapsed = now - self.last_time

        delta = max(0, delivered - self.last_delivered)

        rate = delta / elapsed if elapsed > 0 else 0

        if stopped:
            rate = 0

        try:
            pipe = client.pipeline()

            pipe.hset(METRICS_KEY, "sim_eps", round(rate, 2))
            pipe.hincrby(METRICS_KEY, "produced_total", delta)
            pipe.execute()

            self.last_delivered = delivered
            self.last_time = now

        except Exception as error:
            print("Simulator telemetry error:", error)
