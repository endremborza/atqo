"""Async task queue orchestrator with resource-aware scheduling."""

from .bases import ActorBase, DistAPIBase, SingleCPUActor
from .core import ActorSlot, Scheduler, SchedulerTask
from .distributed_apis import MultiProcAPI, SyncAPI
from .exceptions import (
    ActorBroken,
    NotEnoughResources,
    NotEnoughResourcesToContinue,
    SchedulerStalled,
    UnknownActor,
    UnknownResource,
)
from .locks import FileLock, acquire_lock, get_lock
from .simplified_functions import parallel_consume, parallel_map

__version__ = "2.1.0"

__all__ = [
    "ActorBase",
    "ActorBroken",
    "ActorSlot",
    "DistAPIBase",
    "FileLock",
    "MultiProcAPI",
    "NotEnoughResources",
    "NotEnoughResourcesToContinue",
    "Scheduler",
    "SchedulerStalled",
    "SchedulerTask",
    "SingleCPUActor",
    "SyncAPI",
    "UnknownActor",
    "UnknownResource",
    "acquire_lock",
    "get_lock",
    "parallel_consume",
    "parallel_map",
]
