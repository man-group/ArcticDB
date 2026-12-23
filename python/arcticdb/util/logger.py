"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import inspect
import logging
import os
import re
import sys
from typing import Any, Dict, Union


class GitHubSanitizingHandler(logging.StreamHandler):
    """
    The handler sanitizes messages only when execution is in GitHub
    """

    def emit(self, record: logging.LogRecord):
        # Sanitize the message here
        record.msg = self.sanitize_message(record.msg)
        super().emit(record)

    @staticmethod
    def sanitize_message(message: str) -> str:
        if (os.getenv("GITHUB_ACTIONS") == "true") and isinstance(message, str):
            # Use regex to find and replace sensitive access keys
            sanitized_message = message
            for regexp in [
                r"(secret=)[^\s&]+",
                r"(access=)[^\s&]+",
                r"(.*SECRET_KEY=).*$",
                r"(.*ACCESS_KEY=).*$",
                r"(.*AZURE_CONNECTION_STRING=).*$",
                r"(AccountKey=)([^;]+)",
            ]:
                sanitized_message = re.sub(regexp, r"\1***", sanitized_message, flags=re.IGNORECASE)
            return sanitized_message
        return message


loggers: Dict[str, logging.Logger] = {}


def _caller_module_name_from_stack() -> str:
    # Depth 3 skips _caller_module_name_from_stack -> _caller_module_name -> get_logger to reach caller.
    try:
        stack = inspect.stack()
    except (AttributeError, ValueError):
        return __name__
    if len(stack) <= 3:
        return __name__
    module = inspect.getmodule(stack[3][0])
    return module.__name__ if module is not None else __name__


def _caller_module_name() -> str:
    # Depth 2 skips _caller_module_name and get_logger to reach caller.
    getframe = getattr(sys, "_getframe", None)
    if getframe is not None:
        try:
            caller_name = getframe(2).f_globals.get("__name__")
        except ValueError:
            caller_name = None
        if isinstance(caller_name, str) and caller_name:
            return caller_name
    return _caller_module_name_from_stack()


def get_logger(benchmark_cls: Union[str, Any] = None):
    """
    Creates logger instance with associated console handler.
    The logger name can be either passed as string or class,
    or if not automatically will assume the caller module name
    """
    logLevel = logging.INFO
    if benchmark_cls:
        if isinstance(benchmark_cls, str):
            value = benchmark_cls
        else:
            value = type(benchmark_cls).__name__
        name = value
    else:
        name = _caller_module_name()

    logger = loggers.get(name, None)
    if logger:
        return logger
    logger = logging.getLogger(name)
    logger.setLevel(logLevel)
    console_handler = GitHubSanitizingHandler()
    console_handler.setLevel(logLevel)
    formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    loggers[name] = logger
    return logger


class GitHubSanitizingException(Exception):
    def __init__(self, message: str):
        # Sanitize the message
        sanitized_message = GitHubSanitizingHandler.sanitize_message(message)
        super().__init__(sanitized_message)
