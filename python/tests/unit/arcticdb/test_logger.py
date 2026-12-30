"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import importlib.util
import inspect
import logging
import os
import subprocess
import sys
import textwrap
import types
from pathlib import Path

import arcticdb.util.logger as logger_mod
from arcticdb.util.logger import GitHubSanitizingHandler, get_logger

_TOP_LEVEL_LOGGER = get_logger()


class _SampleBenchmark:
    pass


def test_get_logger_top_level_module_name():
    assert _TOP_LEVEL_LOGGER.name == __name__
    assert isinstance(_TOP_LEVEL_LOGGER, logging.Logger)
    assert get_logger() is _TOP_LEVEL_LOGGER


def test_get_logger_nested_function_uses_caller_module_name():
    def outer():
        def inner():
            return get_logger()

        return inner()

    assert outer().name == __name__
    assert outer() is _TOP_LEVEL_LOGGER


def test_get_logger_explicit_string_and_instance_names():
    str_name = "test_logger_explicit_string_name"
    cls_name = "_SampleBenchmark"
    try:
        lg_str = get_logger(str_name)
        assert lg_str.name == str_name
        assert get_logger(str_name) is lg_str

        lg_obj = get_logger(_SampleBenchmark())
        assert lg_obj.name == cls_name
        assert get_logger(_SampleBenchmark()) is lg_obj
    finally:
        logger_mod.loggers.pop(str_name, None)
        logger_mod.loggers.pop(cls_name, None)


def test_get_logger_submodule_and_main(tmp_path):
    pkg_dir = tmp_path / "sample_logger_pkg"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    submod_path = pkg_dir / "submod.py"
    submod_path.write_text(textwrap.dedent("""
            from arcticdb.util.logger import get_logger
            MODULE_LOGGER = get_logger()
            def from_func():
                return get_logger()
            """))
    mod_name = "sample_logger_pkg.submod"
    spec = importlib.util.spec_from_file_location(mod_name, submod_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = module
    try:
        spec.loader.exec_module(module)
        assert module.MODULE_LOGGER.name == mod_name
        assert module.from_func().name == mod_name
        assert module.from_func() is module.MODULE_LOGGER
    finally:
        sys.modules.pop(mod_name, None)
        logger_mod.loggers.pop(mod_name, None)

    script_path = tmp_path / "run_main.py"
    script_path.write_text(textwrap.dedent("""
            from arcticdb.util.logger import get_logger
            print(get_logger().name)
            """))
    env = os.environ.copy()
    py_root = str(Path(logger_mod.__file__).resolve().parents[2])
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{py_root}{os.pathsep}{existing_pp}" if existing_pp else py_root
    res = subprocess.run([sys.executable, str(script_path)], capture_output=True, text=True, check=True, env=env)
    assert res.stdout.strip() == "__main__"


def test_get_logger_does_not_call_inspect_stack_on_fast_path(monkeypatch):
    def _fail_stack(*_args, **_kwargs):
        raise AssertionError("inspect.stack() should not be called when sys._getframe is available")

    monkeypatch.setattr(inspect, "stack", _fail_stack)
    assert get_logger().name == __name__


def test_get_logger_fallback_when_getframe_unavailable_or_raises(monkeypatch):
    real_getframe = sys._getframe

    def _raise_for_caller_depth(depth=0):
        if depth >= 2:
            raise ValueError("call stack is not deep enough")
        return real_getframe(depth + 1)

    monkeypatch.setattr(sys, "_getframe", _raise_for_caller_depth)
    assert get_logger().name == __name__

    monkeypatch.delattr(sys, "_getframe", raising=False)
    existed = logger_mod.__name__ in logger_mod.loggers
    try:
        fallback_logger = get_logger()
        assert fallback_logger.name == logger_mod.__name__
    finally:
        if not existed:
            logger_mod.loggers.pop(logger_mod.__name__, None)


def test_get_logger_fallback_when_globals_missing_name():
    def _caller():
        return get_logger()

    nameless_caller = types.FunctionType(_caller.__code__, {"get_logger": get_logger})
    result = nameless_caller()
    assert isinstance(result, logging.Logger)
    assert result.name == __name__


def test_github_sanitizing_handler_masks_secrets(monkeypatch):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    sanitized = GitHubSanitizingHandler.sanitize_message("s3://host:bucket?access=MYID&secret=MYSECRET")
    assert "MYID" not in sanitized
    assert "MYSECRET" not in sanitized
    assert "access=***" in sanitized
    assert "secret=***" in sanitized
