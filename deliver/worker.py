import asyncio
import logging
import nats
from nats.js.errors import NotFoundError


LOGGER = logging.getLogger(__name__)

async def worker_coro(worker_id: int, subject, wait_time, inbox_size, natsConfig):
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
            try:
                stream = await js.find_stream_name_by_subject(subject)
            except NotFoundError:
                LOGGER.error(f"{worker_id} exiting - Stream for {subject} Not Found")
                break
            
            sub = await js.pull_subscribe(subject, stream=stream)
            msgs = await sub.fetch(batch=inbox_size)
            for msg in msgs:
                LOGGER.info(f"{worker_id} processed: {msg}")
                await msg.ack()
            await asyncio.sleep(wait_time)

        except (KeyboardInterrupt, SystemExit) as exit_sig:
            LOGGER.warning(f"{worker_id}: exiting due to {exit_sig}")
            _is_running = False
        except Exception as e:
            LOGGER.error(f"{worker_id}: failed processing event: {e}")
            _is_running = False
    else:
        await nc.flush()

        await nc.close()


    
            