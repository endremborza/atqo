"""Async task queue orchestrator with resource-aware scheduling."""

from .bases import ActorBase, DistAPIBase, SingleCPUActor
from .core import ActorSlot, Scheduler, SchedulerTask
from .distributed_apis import (
    MultiProcAPI,
    SyncAPI,
    acquire_lock,
    get_lock,
)
from .exceptions import (
    ActorBroken,
    ImpossibleRateCost,
    NotEnoughResources,
    NotEnoughResourcesToContinue,
    SchedulerStalled,
    UnknownActor,
    UnknownRateLimit,
    UnknownResource,
)
from .rate import RateLimit
from .simplified_functions import parallel_consume, parallel_map

__version__ = "2.1.0"

__all__ = [
    "ActorBase",
    "ActorBroken",
    "ActorSlot",
    "DistAPIBase",
    "ImpossibleRateCost",
    "MultiProcAPI",
    "NotEnoughResources",
    "NotEnoughResourcesToContinue",
    "RateLimit",
    "Scheduler",
    "SchedulerStalled",
    "SchedulerTask",
    "SingleCPUActor",
    "SyncAPI",
    "UnknownActor",
    "UnknownRateLimit",
    "UnknownResource",
    "acquire_lock",
    "get_lock",
    "parallel_consume",
    "parallel_map",
]
