"""
Custom loop exceptions:
    TinyLoopError:
        - InvalidCoroutineError(TypeError)
        - RuntimeError
        - InvalidStateError
"""


class TinyLoopError(Exception):
    """
    base class for errors caused in the loop
    """


class InvalidCoroutineError(TinyLoopError, TypeError):
    def __init__(self, message, *, obj=None) -> None:
        super().__init__(message)
        self.obj = obj
