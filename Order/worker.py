import asyncio
import logging
import nats
from nats.js.errors import NotFoundError, BadRequestError
from Order.utils import digest_event


LOGGER = logging.getLogger(__name__)

async def worker_coro(worker_id: int, queue, natsConfig):
    """Worker function to facilitate async event processing"""
    connections = natsConfig.get("servers", [])
    if not len(connections) > 0:
        LOGGER.error(f"{worker_id}: Exiting - No NATS connections")
        return

    # create nats connection
    nc  = await nats.connect(connections)

    # create jetstream context
    js = nc.jetstream()
    _is_running = True
    while _is_running:
        try:
            event = await queue.get()
            if event is None:
                LOGGER.warning(f"{worker_id}: Empty event!!!")
                continue

            subject, stream, event = digest_event(event)
            if (subject is None) or (stream is None):
                LOGGER.error(f"{worker_id}: Invalid event, missing Subject or Stream")
                continue

            
            try:
                stream = await js.find_stream_name_by_subject(subject)
            except NotFoundError:
                LOGGER.warning(f"Stream not found. Creating....{stream}")
                stream_info = await js.stream_info(stream)
                stream = await js.add_stream(name=stream, subjects=[subject,])
            except BadRequestError as e:
                stream_info = await js.stream_info(stream)
                stream = stream_info.config.name
                LOGGER.info(stream_info)
                break
            
            ack = await js.publish(subject, event.encode("utf-8'"))
            LOGGER.info(f"{worker_id}: pushed message successfully: {ack}")

        except (KeyboardInterrupt, SystemExit) as exit_sig:
            LOGGER.warning(f"{worker_id}: exiting due to {exit_sig}")
            _is_running = False
        except Exception as e:
            LOGGER.error(f"{worker_id}: failed processing event: {e}")
            _is_running = False
            raise
    else:
        await nc.flush()
        await nc.close()


    
            