


import asyncio
import logging

from deliver.worker import worker_coro


def subscriber(subjects:dict, loop: asyncio.AbstractEventLoop, natsConfig: dict):
    for key, val in subjects.items():
        sub_name = key
        inbox_size = val["inbox_size"]
        worker_count = val['worker_count']
        wait_time = val['wait_time']
        for id in range(worker_count):
            loop.create_task(
                worker_coro(
                    id, sub_name,
                    wait_time, inbox_size, natsConfig
                )
            )
    

    
def create_subscriber(natsConfig):
    subjects = {
        "order.created": {
            "wait_time": 2,
            "inbox_size": 100, 
            "worker_count": 100
        },
        "order.updated": {
            "wait_time": 2,
            "inbox_size": 100,
            "worker_count": 10
        },
        "order.deleted": {
            "wait_time": 2,
            "inbox_size": 100,
            "worker_count": 10
        },
    }
    loop = asyncio.new_event_loop()

    subscriber(subjects, loop, natsConfig)
    logging.info(f"Subscriber created, starting loop....")
    loop.run_forever()