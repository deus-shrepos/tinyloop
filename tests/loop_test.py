import time

import pytest
from tinyloop.exceptions import InvalidCoroutineError
from tinyloop.loop import Kernel, sleep


@pytest.fixture
def loop():
    kernel = Kernel(clock=lambda: time.monotonic)
    return kernel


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
