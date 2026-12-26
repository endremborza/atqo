import logging
from abc import ABC, abstractmethod
from asyncio import Future
from typing import TYPE_CHECKING, ClassVar

if TYPE_CHECKING:
    from .core import SchedulerTask  # pragma: no cover


class ActorBase(ABC):
    requirements: ClassVar[dict[str, int]] = {}

    @abstractmethod
    def consume(self, task_arg):
        pass  # pragma: no cover

    def stop(self):
        pass  # pragma: no cover

    def _log(self, msg, **kwargs):
        logging.getLogger(f"atqo.{type(self).__name__}").info(
            f"{msg} {kwargs}" if kwargs else msg
        )


class SingleCPUActor(ActorBase):
    requirements: ClassVar[dict[str, int]] = {"cpu": 1}

    def consume(self, task_arg):  # pragma: no cover
        raise NotImplementedError


class DistAPIBase(ABC):
    """Runs actors for the scheduler. The defaults start, stop and run actors
    inline on the event loop thread; a backend whose calls block overrides
    them to run elsewhere. A future of ``get_future`` that raises
    ``ActorBroken`` has its actor replaced."""

    @property
    def exception(self):
        return Exception

    def join(self):
        pass

    async def start_actor(self, actor_creator) -> ActorBase:
        return actor_creator()

    async def stop_actor(self, actor: ActorBase) -> None:
        actor.stop()

    @staticmethod
    def get_future(actor: ActorBase, next_task: "SchedulerTask") -> Future:
        f = Future()
        f.set_result(actor.consume(next_task.argument))
        return f

    @staticmethod
    def parse_exception(e):
        return e
