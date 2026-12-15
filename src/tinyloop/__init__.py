import asyncio
import time

from .log import log, setup_logger
from .loop import Kernel, join, sleep, spawn


def main() -> None:
    setup_logger()
    log.info("----TESTING----")

    async def fetch_something() -> int:
        log.info("worker is fetching")
        await sleep(0.1)
        log.info("worker is finished")
        return 100

    async def log_fetch(worker) -> None:
        log.info("log is waiting on the worker")
        result = await join(worker)
        log.info("Fetched %s", result)

    async def main() -> None:
        worker = await spawn(fetch_something(), "worker")
        log.info("Now spawning log_fetch")
        await spawn(log_fetch(worker), "log")
        log.info("main is waiting on the fetch")
        result = await join(worker)
        log.info("main got the result as well %s", result)

    loop = Kernel(clock=lambda: time.monotonic())
    loop.run(main())
