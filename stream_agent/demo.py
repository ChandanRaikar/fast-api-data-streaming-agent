"""Generate synthetic normal readings followed by periodic outliers."""
import argparse
import random
import time
from stream_agent.config import settings
from stream_agent.kafka import Publisher
from stream_agent.models import Event


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--count", type=int, default=120, help="0 = continuous")
    p.add_argument("--interval", type=float, default=0.2)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--source", default="edge-01")
    args = p.parse_args()
    if args.count < 0 or args.interval < 0:
        p.error("Count and interval must be nonnegative")
    rng = random.Random(args.seed)
    pub = Publisher(settings)
    i = 0
    try:
        while args.count == 0 or i < args.count:
            spike = i >= 30 and i % 17 == 0
            event = Event(source=args.source, metric="request_latency_ms",
                          value=round(rng.gauss(100, 5) + (75 if spike else 0), 2),
                          tags={"environment": "demo"})
            pub.send(settings.input_topic, event.partition_key, event.model_dump_json())
            print(f"{i + 1}: {event.value:.2f} ms" + (" [synthetic spike]" if spike else ""), flush=True)
            i += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
