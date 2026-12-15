import time

import pytest
from typing import Any
from collections.abc import Coroutine
from tinyloop.exceptions import InvalidCoroutineError
from tinyloop.loop import Kernel, sleep, spawn, join


@pytest.fixture
def loop():
    kernel = Kernel(clock=time.monotonic)
    return kernel


def yielder(coro: Coroutine) -> Any:
    value = None
    try:
        _ = coro.send(None)
    except StopIteration as e:
        value = e.value
    coro.close()
    return value


@pytest.mark.parametrize(
    "values",
    [
        pytest.param(10, id="int"),
        pytest.param(3.5, id="float"),
        pytest.param(True, id="bool"),
        pytest.param(None, id="none"),
        pytest.param(lambda x: x, id="plain-function"),
        pytest.param(sleep, id="coroutine-function-not-called"),
    ],
)
def test_kernel_rejects_non_coroutine_types(loop, values) -> None:
    with pytest.raises(InvalidCoroutineError):
        loop.run(values)


def test_trap_call_sleep_with_negative_value() -> None:
    async def worker_with_negative_sleep() -> int:
        await sleep(-1)

    async def main():
        _ = await worker_with_negative_sleep()

    with pytest.raises(ValueError):
        yielder(main())


def test_trap_call_spawn_with_non_coroutine() -> None:

    async def main():
        _ = await spawn(lambda: sleep(0.5))

    with pytest.raises(TypeError):
        yielder(main())


def test_trap_call_join_with_non_task() -> None:
    async def main():
        _ = await join(lambda: sleep(0.5))

    with pytest.raises(TypeError):
        yielder(main())
