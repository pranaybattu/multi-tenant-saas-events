"""Print the ingest consumer group's lag every few seconds.

uv run python loadtest/lag.py --until-lag 0      # exit once caught up; prints catch-up time
"""

import argparse
import asyncio
import os
import time

from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument(
        "--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    p.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "usage-events"))
    p.add_argument("--group", default=os.environ.get("KAFKA_GROUP_ID", "usage-ingest"))
    p.add_argument("--interval", type=float, default=5)
    p.add_argument("--until-lag", type=int, help="exit once total lag is at or below this")
    p.add_argument("--timeout", type=float, default=3 * 3600)
    a = p.parse_args()

    admin = AIOKafkaAdminClient(bootstrap_servers=a.bootstrap)
    consumer = AIOKafkaConsumer(bootstrap_servers=a.bootstrap)  # metadata only, never joins
    await admin.start()
    await consumer.start()
    start = time.monotonic()
    try:
        while time.monotonic() - start < a.timeout:
            committed = {
                tp: om.offset
                for tp, om in (await admin.list_consumer_group_offsets(a.group)).items()
                if tp.topic == a.topic
            }
            ends = await consumer.end_offsets(list(committed)) if committed else {}
            lag = {tp.partition: ends[tp] - off for tp, off in committed.items()}
            total = sum(lag.values())
            worst = max(lag.items(), key=lambda kv: kv[1], default=(None, 0))
            print(
                f"t={time.monotonic() - start:.0f}s lag={total} "
                f"worst=partition {worst[0]} ({worst[1]})",
                flush=True,
            )
            if a.until_lag is not None and committed and total <= a.until_lag:
                print(f"caught up (lag <= {a.until_lag}) after {time.monotonic() - start:.0f}s")
                return
            await asyncio.sleep(a.interval)
        raise SystemExit("timed out waiting for lag" if a.until_lag is not None else 0)
    finally:
        await consumer.stop()
        await admin.close()


if __name__ == "__main__":
    asyncio.run(main())
