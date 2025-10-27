import asyncio
import logging
from Order.backends import AbstractMsgBus, load_backend
from Order.utils import digest_event


LOGGER = logging.getLogger(__name__)


async def worker_coro(worker_id: int, queue, natsConfig):
    """Worker function to facilitate async event processing"""
    backend: AbstractMsgBus = load_backend()

    _is_running = True
    while _is_running:
        try:
            event = await queue.get()
            if event is None:
                LOGGER.warning(f"{worker_id}: Empty event!!!")
                continue

            subject, stream, event = digest_event(event)
            
            ack = await backend.publish(subject, event.encode("utf-8'"))
            LOGGER.info(f"{worker_id}: pushed message successfully: {ack}")

        except (KeyboardInterrupt, SystemExit) as exit_sig:
            LOGGER.warning(f"{worker_id}: exiting due to {exit_sig}")
            _is_running = False
        except Exception as e:
            LOGGER.error(f"{worker_id}: failed processing event: {e}")
            _is_running = False
            raise
    else:
        await backend.close()
