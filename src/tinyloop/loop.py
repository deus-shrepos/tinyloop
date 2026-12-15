"""
Tinyloop: coroutine runtime
"""

from __future__ import annotations

import heapq
import inspect
import reprlib
import selectors
import time
from collections import deque
from collections.abc import Callable, Coroutine, Generator
from enum import StrEnum
from itertools import count
from socket import socket
from types import coroutine
from typing import Any

from tinyloop.exceptions import InvalidCoroutineError

from .log import Tags, log


class Op(StrEnum):
    SLEEP = "sleep"
    READ_WAIT = "read_wait"
    WRITE_WAIT = "write_wait"
    SPAWN = "spawn"
    JOIN = "join"


type Request = tuple[Op, tuple[object, ...]]
type SleepEntry = tuple[float, int, Task]


# Trap calls
@coroutine
def _trap(op: Op, *args: object) -> Generator[Request, object, object]:
    return (yield op, args)


async def sleep(seconds: float) -> None:
    """
    Suspends the task for at least "seconds".
    Other tasks run in the meantime run.
    """
    if seconds < 0:
        raise ValueError("seconds must be greate than 0")
    await _trap(Op.SLEEP, seconds)


async def read_wait(sock: socket) -> None:
    """
    Suspends until sock is readable
    Therefore, recv() or accept() won't block.
    """
    await _trap(Op.READ_WAIT, sock)


async def write_wait(sock: socket) -> None:
    """
    Suspend until "sock" is writeable
    """
    await _trap(Op.WRITE_WAIT, sock)


async def join(task: Task) -> Any:
    return await _trap(Op.JOIN, task)


async def spawn(
    coro: Coroutine[object, object, object], name: str | None = None
) -> Task:
    """
    Start 'coro' as a new task and return its Task at once
    """
    if not inspect.iscoroutine(coro):
        raise TypeError(f"spawn() needs a coroutine object, got {type(coro).__name__}")
    task = await _trap(Op.SPAWN, coro, name)
    if not isinstance(task, Task):
        raise RuntimeError(f"Kernel answered spawn with {task!r}")
    return task


class Task:
    """
    Task represents as an asbstraction over a coroutine
    """

    def __init__(self, coroutine: Coroutine, name: str) -> None:
        self.coro = coroutine
        self.name = name
        self.send_value: Task | None = None
        self.error = None
        self.result = None
        self.done = None
        self.pending_exc: Exception | None = None
        self.joiners: list[Task] = []

    def __repr__(self) -> str:
        match self:
            case Task(error=Exception() as err):
                return f"<Task {self.name} failed {err!r}?>"
            case Task(done=True):
                return f"<Task {self.name} done result={reprlib.repr(self.result)}"
            case Task(send_value=Task() as other):
                return f"<Task {self.name} send={other.name}>>"
            case Task(send_value=None):
                return f"<Task {self.name}>"
            case _:
                return f"<Task {self.name} send={reprlib.repr(self.send_value)}"


class Kernel:
    """
    Kernel is essentially the event loop that holds the following
    state:
    1) a clock function
    2) a ready queue
    3) a sequence counter
    4) a selector

    """

    def __init__(self, clock: Callable[[], time.monotonic]) -> None:
        self.main_task: Task | None = None
        self.ready_queue: deque[Task] = deque()
        self.sleeping: list[SleepEntry] = []  # (deadline, seq, task) for tasks
        self.seq = count(0)  # tie-breaker for equal deadlines
        self.clock = clock
        self.selector = selectors.DefaultSelector()

    def _new_task(self, coro: Coroutine, name: str) -> Task:
        log.event(Tags.TASK, name, "created", "joins the ready queue")
        task = Task(coro, name)
        self.ready_queue.append(task)
        return task

    def _poll_io(self, timeout):
        log.event(
            Tags.POLL,
            "-",
            f"timeout={timeout}",
            "ask the selector which sockets are ready",
        )
        for key, _ in self.selector.select(timeout=timeout):
            log.event(
                Tags.WAKE,
                getattr(key.data, "name", "?"),
                "socket ready",
                "unregistered, back to the ready queue",
            )
            self.selector.unregister(key.fd)
            self.ready_queue.append(key.data)

    def _wake_sleepers(self) -> None:
        if not self.sleeping:
            return
        timeout, _, task = self.sleeping[0]
        if self.clock() > timeout:
            _, _, task = heapq.heappop(self.sleeping)
            log.event(
                Tags.WAKE,
                task.name,
                "deadline",
                "sleep is over, back to the ready queue",
            )
            self.ready_queue.append(task)
        else:
            log.event(Tags.WAKE, task.name, "sleeping", "task still sleeping")

    def _next_timeout(self) -> float | None:
        if self.ready_queue:
            return 0
        elif self.sleeping:
            deadline, _, _ = self.sleeping[0]
            task_timeout = deadline - self.clock()
            if task_timeout < 0:
                return 0
            return task_timeout
        else:
            return 0

    def _step(self, task: Task) -> tuple[Task, Request] | None:
        try:
            if task.pending_exc:
                # if the task reports an error
                # we set the exception on it and put it back
                # on the ready queue where it can be sent back
                # to the calling coroutine
                log.event(
                    Tags.RESUME,
                    task.name,
                    f"throw({type(task.pending_exc).__name__})",
                    "raise the pending exception at its await",
                )
                task.coro.throw(task.pending_exc)
                self.ready_queue.append(task)
                return None
            else:
                log.event(
                    Tags.RESUME,
                    task.name,
                    f"send({reprlib.repr(task.send_value)})",
                    "continue from its paused yield",
                )
                request = task.coro.send(task.send_value)
            match request:
                case (Op() as op, tuple() as args):
                    log.event(
                        Tags.YIELD,
                        task.name,
                        f"{op}{reprlib.repr(args)}",
                        "asks the kernel",
                    )
                    return task, (op, args)
                case _:
                    log.event(
                        Tags.ERROR,
                        task.name,
                        reprlib.repr(request),
                        "invalid request, gets RuntimeError next turn",
                    )
                    task.pending_exc = RuntimeError("invalid trap request")
                    self.ready_queue.append(task)
                    return None
        except StopIteration as e:
            task.send_value = None
            log.event(Tags.FINISH, task.name, "StopIteration", "coroutine returned")
            self._finish(task, result=e.value)
            return None
        except Exception as exc:
            log.event(
                Tags.ERROR,
                task.name,
                repr(exc),
                "uncaught, stored as the task's error",
                exc_info=exc,
            )
            self._finish(task, error=exc)
            return None

    def _handle(self, task: Task, op: Op, args) -> None:
        match op:
            case Op.SLEEP:
                (seconds,) = args
                log.event(
                    Tags.PARK, task.name, f"heap +{seconds}s", "waits in the sleep heap"
                )
                heapq.heappush(
                    self.sleeping,
                    (float(self.clock() + seconds), next(self.seq), task),
                )
            case Op.SPAWN:
                log.event(
                    Tags.SPAWN,
                    task.name,
                    reprlib.repr(args),
                    "kernel creates the child",
                )
                new_task = self._new_task(*args)
                task.send_value = new_task
                self.ready_queue.append(task)
                log.event(
                    Tags.REQUEUE,
                    task.name,
                    f"reply={new_task.name}",
                    "gets the new task next turn",
                )
            case Op.JOIN:
                (target,) = args
                match target:
                    case Task() as target:
                        log.event(
                            Tags.JOIN,
                            task.name,
                            f"join({target.name})",
                            "wants its result",
                        )
                        if not task.done:
                            log.event(
                                Tags.PARK,
                                task.name,
                                f"{target.name}.joiners",
                                "target still running",
                            )
                            task.joiners.append(target)
                            return
                        log.event(
                            Tags.JOIN,
                            task.name,
                            f"{target.name} done",
                            "gets its result",
                        )
                        if task.pending_exc:
                            task.pending_exc = target.pending_exc
                        task.send_value = target.result
                    case _:
                        log.event(
                            Tags.ERROR,
                            task.name,
                            reprlib.repr(args),
                            "join needs a Task",
                        )
                        task.pending_exc = TypeError("Expected Task() type")
            case Op.READ_WAIT | op.WRITE_WAIT as wait_op:
                sock = (args,)
                match sock:
                    case (socket() as sock,):
                        if wait_op == Op.READ_WAIT:
                            event = selectors.EVENT_READ
                        if wait_op == Op.WRITE_WAIT:
                            event = selectors.EVENT_WRITE
                        log.event(
                            Tags.PARK,
                            task.name,
                            f"io {wait_op}",
                            "waits for the socket",
                        )
                        self.selector.register(sock, event, task)
                    case _:
                        log.event(
                            Tags.ERROR,
                            task.name,
                            reprlib.repr(args),
                            "wait needs a socket",
                        )
                        task.pending_exc = TypeError("Expected socket() type")

    def run(self, coro: Coroutine) -> None:
        if not inspect.iscoroutine(coro):
            raise InvalidCoroutineError(
                f"run() expected a coroutine, got {type(coro).__name__}", obj=coro
            )
        _pass = 0
        self._new_task(coro, "main")
        # we need to make sure none of the tasks are remaining
        while self.ready_queue or self.sleeping or self.selector.get_map():
            log.event(Tags.PASS, "-", str(_pass))
            log.event(
                Tags.STATE,
                "-",
                f"ready={[t.name for t in self.ready_queue]}",
                f"heap={[entry[2].name for entry in self.sleeping]} "
                f"io={len(self.selector.get_map())}",
            )
            timeout = self._next_timeout()
            self._poll_io(timeout)
            self._wake_sleepers()
            request = self._step(self.ready_queue.popleft())
            if request is None:
                continue
            op = request[1][0]
            args = request[1][1]
            self._handle(request[0], op, args)
            _pass += 1

    def _finish(self, task: Task, result=None, error=None) -> None:
        log.event(
            Tags.FINISH,
            task.name,
            f"error={error!r}"
            if error is not None
            else f"result={reprlib.repr(result)}",
            f"wakes {[joiner.name for joiner in task.joiners]}",
        )
        task.result = result
        task.error = error
        for joiner in task.joiners:
            joiner.send_value = result
            joiner.error = None
            self.ready_queue.append(joiner)
        task.joiners = []
