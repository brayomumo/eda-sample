import asyncio
import logging
import nats
from nats.js.errors import NotFoundError, BadRequestError

LOGGER = logging.getLogger(__name__)

settings = {
    "EVENTING": {
        "BACKEND": {
            "eventing.backends.NATSBackend": {
                "servers": ["nats://localhost:4222", "nats://nats-dev.com"],
                "publisher_wait_time": 200,
            },
            
        }
    }
}

# "sil_eventing.backend.MemoryBackend": {
#                 "publisher_wait_time": 1,
#             },
class AbstractMsgBus:
    def publish(self, subject, message):
        raise NotImplementedError

    def consume(self, subject, message):
        raise NotImplemented


class NatsBus(AbstractMsgBus):

    def __init__(self) -> None:
        self._connect()

    async def _connect(self):
        connections = ("servers", [])
        if not len(connections) > 0:
            raise ConnectionError

        self.__connection = await nats.connect(connections)
        self.__js = self.__connection.jetstream()

    async def __get_stream(self, subject):
        try:
            stream = await self.__js.find_stream_name_by_subject(subject)
        except NotFoundError:
            LOGGER.warning(f"Stream not found. Creating....{stream}")
            stream_info = await self.__js.stream_info(stream)
            stream = await self.__js.add_stream(
                name=stream,
                subjects=[
                    subject,
                ],
            )
        except BadRequestError as e:
            stream_info = await self.__js.stream_info(stream)
            stream = stream_info.config.name
            LOGGER.info(stream_info)
            return False
        
    async def publish(self, subject, message):
        stream = await self.__get_stream(subject)
        ack = await self.__js.publish(subject, message.encode("utf-8'"), stream=stream)
        return ack

    def consume(self, subject, message):
        return True
    
    async def close(self):
        await self.__connection.drain()
        await self.__connection.close()

class MemoryBackend(AbstractMsgBus):

    def __init__(self) -> None:
        self.events = dict()

    def publish(self, subject, message):
        current  = self.events.get(subject, [])
        current.append(message)
        self.events[subject] = current


def load_backend():
    from importlib import import_module
    return import_module(settings["EVENTING"]['BACKEND'])()

