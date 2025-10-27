import asyncio
import logging
import time

from Order.utils import producer_gen
from Order.worker import worker_coro

LOGGER = logging.getLogger(__name__)


async def producer_coro(queue, wait_time = 5):
    subjects = [
        "order.created",
        "order.updated",
        "order.deleted"
    ]
    _is_running = True
    while _is_running:
        try:
            for event in producer_gen(subjects):
                await queue.put(event)
            
            LOGGER.info(f"producer done pushing events, waiting for {wait_time}s")
            await asyncio.sleep(wait_time)
        except (KeyboardInterrupt, SystemExit):
            LOGGER.warning("producer exiting...")
            _is_running = False
        except Exception as e:
            LOGGER.error(f"producer got an exception: {e}")
            _is_running = False


async def check_tasks(loop: asyncio.AbstractEventLoop):
    current_events = asyncio.all_tasks()

    for task in current_events:
        is_paused = (
            (task.cancelled() or task.done())
        )
        if is_paused:
            ...



def create_producer(natsConfig, worker_count = 5):
    loop = asyncio.new_event_loop()

    queue = asyncio.Queue()

    loop.create_task(producer_coro(queue))
    time.sleep(1)

    for id in range(worker_count):
        loop.create_task(worker_coro(
            id, queue, natsConfig
        ))
    
    LOGGER.info("Created eventloop and submitted tasks successfully...")
    loop.run_forever()