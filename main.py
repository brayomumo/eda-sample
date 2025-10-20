import logging
import sys
from multiprocessing import Process
from time import sleep
from Order.publisher import create_producer

from deliver.consumer import create_subscriber


natsConfig = {
    "servers": [
        "nats://127.0.0.1:4222"
    ]
}


if __name__ == "__main__":
    start_type = sys.argv[1]
    match start_type:
        case "producer":
            create_producer(natsConfig)
        case "consumer":
            create_subscriber(natsConfig)
