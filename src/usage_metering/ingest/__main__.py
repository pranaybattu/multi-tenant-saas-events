"""Entry point: `python -m usage_metering.ingest`.

SIGTERM/SIGINT only set an event; the loop notices between batches, so the in-flight batch
is written and its offsets committed before the process exits.
"""

import asyncio
import signal

from usage_metering.core.config import get_settings
from usage_metering.core.logging import configure_logging
from usage_metering.db.engine import create_database
from usage_metering.ingest.consumer import run


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    db = create_database(settings)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await run(settings, db.write, stop)
    finally:
        await db.dispose()


if __name__ == "__main__":
    asyncio.run(main())
