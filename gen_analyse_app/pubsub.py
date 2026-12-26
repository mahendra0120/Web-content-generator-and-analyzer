import asyncio
import threading
from typing import Any

Subscriber = tuple[asyncio.AbstractEventLoop, asyncio.Queue[dict[str, Any]]]


class PubSubHub:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._channels: dict[str, set[Subscriber]] = {}

    def subscribe(self, channel_id: str) -> Subscriber:
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        sub = (loop, queue)
        with self._lock:
            self._channels.setdefault(channel_id, set()).add(sub)
        return sub

    def unsubscribe(self, channel_id: str, sub: Subscriber) -> None:
        with self._lock:
            subs = self._channels.get(channel_id)
            if not subs:
                return
            subs.discard(sub)
            if not subs:
                del self._channels[channel_id]

    def publish(self, channel_id: str, event: str, data: dict[str, Any]) -> None:
        message = {"event": event, "data": data}
        with self._lock:
            subs = list(self._channels.get(channel_id, ()))

        for loop, queue in subs:
            if loop.is_closed():
                continue
            try:
                loop.call_soon_threadsafe(queue.put_nowait, message)
            except RuntimeError:
                continue


hub = PubSubHub()
