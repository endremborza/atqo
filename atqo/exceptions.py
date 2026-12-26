import traceback


class ActorListenBreaker(Exception):
    pass


class ActorBroken(ActorListenBreaker):
    """The actor failed while it held a task (its worker died, or the channel
    to it broke), so its state is unknown: it is replaced, and the attempt
    counts against the task's ``allowed_fail_count``. A dist API raises it from
    the future of ``get_future``; a task out of attempts has it as its result."""


class NotEnoughResources(Exception):
    pass


class NotEnoughResourcesToContinue(NotEnoughResources):
    pass


class UnknownResource(Exception):
    pass


class UnknownRateLimit(Exception):
    pass


class ImpossibleRateCost(Exception):
    pass


class UnknownActor(Exception):
    pass


class SchedulerStalled(Exception):
    pass


class RemoteTraceback(Exception):
    pass


class DistantException(Exception):
    """Ships a worker exception across the process boundary with its traceback
    as text, since traceback objects do not pickle."""

    def __init__(self, e: Exception, tb: str) -> None:
        super().__init__(e, tb)
        self.e = e
        self.tb = tb

    @classmethod
    def wrap(cls, e: Exception) -> "DistantException":
        return cls(e, "".join(traceback.format_exception(e)))

    def unwrap(self) -> Exception:
        self.e.__cause__ = RemoteTraceback(f'\n"""\n{self.tb}"""')
        return self.e
