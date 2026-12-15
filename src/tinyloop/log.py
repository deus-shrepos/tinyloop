"""
Custom logger for the tinyloop
"""

import logging
import sys
from enum import StrEnum

from rich.console import Console
from rich.logging import RichHandler


class Tags(StrEnum):
    LOOP = "[LOOP]"
    PASS = "[PASS]"
    STATE = "[STATE]"
    POLL = "[POLL]"
    TASK = "[TASK]"
    RESUME = "[RESUME]"
    YIELD = "[YIELD]"
    SPAWN = "[SPAWN]"
    JOIN = "[JOIN]"
    SLEEP = "[SLEEP]"
    READ_WAIT = "[READ_WAIT]"
    WRITE_WAIT = "[WRITE_WAIT]"
    PARK = "[PARK]"
    REQUEUE = "[REQUEUE]"
    WAIT = "[WAIT]"
    WAKE = "[WAKE]"
    FINISH = "[FINISH]"
    ERROR = "[ERROR]"
    END = "[END]"


class TinyLogger(logging.Logger):
    """A normal Logger plus one method for kernel events."""

    def event(
        self,
        tag: Tags,
        task: str,
        details: str = "",
        why: str = "",
        exc_info: BaseException | None = None,
    ) -> None:
        if self.isEnabledFor(logging.DEBUG):
            self._log(
                logging.DEBUG,
                "%-10s %-8s %-26s %s",
                (tag, task, details, why),
                exc_info=exc_info,
                stacklevel=1,
            )


logging.setLoggerClass(TinyLogger) # set the custom logger class
_logger = logging.getLogger("tinyloop")
logging.setLoggerClass(logging.Logger)  # reset here
assert isinstance(_logger, TinyLogger)
log: TinyLogger = _logger


def setup_logger(log_level: int = logging.DEBUG) -> None:
    if log.handlers:
        return
    handler: logging.Handler
    if sys.stderr.isatty():  # are we writing to the terminal?
        handler = RichHandler(
            console=Console(stderr=True, width=160),
            show_time=False,
            show_path=False,
            show_level=False,
            rich_tracebacks=True,
            markup=False,
            keywords=[str(tag) for tag in Tags],
        )
    else:
        # plain handler for pipes, containers and CI
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
        )
    log.addHandler(handler)
    log.setLevel(log_level)
    log.propagate = False
