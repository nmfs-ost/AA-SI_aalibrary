"""Running one function over many files: with threads, with processes, or
one at a time (issue #30).

`run_in_parallel(func, items, parallel)` is `[func(item) for item in items]`
with a progress bar, run three ways:

* "threads" (the default): several at a time in this Python process. Works
  everywhere: scripts, Spyder, Jupyter, the Windows command prompt.
* "processes": several at a time in separate Python processes. On Windows
  (and macOS) each worker starts a new Python that imports the script that's
  running, so this only works from a script whose code is under
  ``if __name__ == "__main__":``, and not in consoles that run code without a
  ``__main__.__spec__`` (Spyder, for one). Where it can't work, or the
  process pool fails to start, it says why and uses threads instead.
* "off": one at a time, nothing in parallel.

The default can be set for a computer with the AALIBRARY_PARALLEL
environment variable (e.g. ``setx AALIBRARY_PARALLEL off`` on Windows), so
no code needs changing.
"""

from __future__ import annotations

import ast
import multiprocessing
import os
import pickle
import sys
import tokenize
from collections.abc import Callable, Iterable
from concurrent.futures.process import BrokenProcessPool

from tqdm import tqdm
from tqdm.contrib.concurrent import process_map, thread_map

MODES = ("threads", "processes", "off")
ENV_VAR = "AALIBRARY_PARALLEL"

_ALIASES = {
    "thread": "threads",
    "threading": "threads",
    "multithreading": "threads",
    "on": "threads",
    "true": "threads",
    "yes": "threads",
    "1": "threads",
    "process": "processes",
    "multiprocessing": "processes",
    "none": "off",
    "serial": "off",
    "false": "off",
    "no": "off",
    "0": "off",
}


def parallel_mode(parallel: str | bool | None = None) -> str:
    """The way to run: one of "threads", "processes" or "off".

    Args:
        parallel (str | bool | None, optional): "threads", "processes" or
            "off" (True means "threads", False means "off"). Defaults to None:
            the AALIBRARY_PARALLEL environment variable if it's set, else
            "threads".

    Returns:
        str: "threads", "processes" or "off".
    """
    source = ""
    if parallel is None:
        from_env = os.environ.get(ENV_VAR, "").strip()
        if from_env:
            source = f" (from the {ENV_VAR} environment variable)"
        parallel = from_env or "threads"
    if parallel is True:
        return "threads"
    if parallel is False:
        return "off"
    mode = str(parallel).strip().lower()
    mode = _ALIASES.get(mode, mode)
    if mode not in MODES:
        raise ValueError(
            f"parallel must be one of {MODES}, not {parallel!r}{source}."
        )
    return mode


def why_processes_cannot_run() -> str | None:
    """Why a pool of worker processes can't be started from here, or None
    when it can.

    Returns:
        str | None: The reason, in plain words, or None.
    """
    main = sys.modules.get("__main__")
    if main is not None and not hasattr(main, "__spec__"):
        # multiprocessing reads __main__.__spec__ to start each worker; this
        # is the AttributeError in issue #30.
        return (
            "this Python session runs code without a `__main__.__spec__` "
            "(Spyder and some other consoles do), which worker processes "
            "need"
        )
    method = multiprocessing.get_start_method(allow_none=True)
    if method is None:  # not set yet: the first one listed is the default
        method = multiprocessing.get_all_start_methods()[0]
    if method == "fork":
        return None  # workers are copies of this process; nothing re-runs
    # "spawn" (Windows, macOS) or "forkserver": each worker is a new Python
    # that runs the main script again, except the code under its
    # `if __name__ == "__main__":`.
    main_file = getattr(main, "__file__", None)
    if not main_file:
        return None  # an interactive session: there's no script to re-run
    if _called_under_main_guard(main, main_file):
        return None
    return (
        'the script isn\'t run under `if __name__ == "__main__":`, so each '
        "worker process would run the whole script again"
    )


def _called_under_main_guard(main, main_file: str) -> bool:
    """Whether this call comes from code under the main script's
    `if __name__ == "__main__":`."""
    line = None
    frame = sys._getframe(1)
    while frame is not None:  # the outermost frame of the script itself
        if (
            frame.f_globals is getattr(main, "__dict__", None)
            and frame.f_code.co_name == "<module>"
        ):
            line = frame.f_lineno
        frame = frame.f_back
    if line is None:
        return False
    try:
        with tokenize.open(main_file) as f:  # honours a coding: line
            tree = ast.parse(f.read())
    except (OSError, SyntaxError, ValueError, UnicodeDecodeError):
        return False
    return any(
        isinstance(node, ast.If)
        and _is_main_test(node.test)
        and node.lineno <= line <= node.end_lineno
        for node in tree.body
    )


def _is_main_test(test: ast.expr) -> bool:
    """`__name__ == "__main__"`, either way round."""
    if not (
        isinstance(test, ast.Compare)
        and len(test.ops) == 1
        and isinstance(test.ops[0], ast.Eq)
    ):
        return False
    sides = [test.left, test.comparators[0]]
    names = [s.id for s in sides if isinstance(s, ast.Name)]
    values = [s.value for s in sides if isinstance(s, ast.Constant)]
    return names == ["__name__"] and values == ["__main__"]


def _failed_in_func(error: BaseException) -> bool:
    """Whether an error from a process pool was raised by the function
    itself, in a worker (rather than by the pool)."""
    return type(error.__cause__).__name__ == "_RemoteTraceback"


def run_in_parallel(
    func: Callable,
    items: Iterable,
    parallel: str | bool | None = None,
    desc: str = "",
    leave: bool = False,
) -> list:
    """`[func(item) for item in items]`, run with threads, processes or one at
    a time, with a progress bar.

    Args:
        func (Callable): Required. Takes one item. For "processes" it must be
            importable (defined at the top level of a module).
        items (Iterable): Required. The items, e.g. file paths.
        parallel (str | bool | None, optional): "threads", "processes" or
            "off". Defaults to None: the AALIBRARY_PARALLEL environment
            variable, else "threads". When processes can't be used here, it
            says why and uses threads.
        desc (str, optional): The progress bar's label. Defaults to "".
        leave (bool, optional): Whether to keep the progress bar when done.
            Defaults to False.

    Returns:
        list: The results, in the order of `items`.
    """
    items = list(items)
    mode = parallel_mode(parallel)
    if not items:
        return []
    if mode == "processes":
        problem = why_processes_cannot_run()
        if problem is None:
            try:
                return process_map(
                    func, items, chunksize=1, desc=desc, leave=leave
                )
            except (
                BrokenProcessPool,
                pickle.PicklingError,
                AttributeError,
                RuntimeError,
                OSError,
            ) as e:
                if _failed_in_func(e):
                    raise
                problem = f"the worker processes failed ({e!r})"
        print(
            f"NOTE: using threads instead of processes: {problem}. To stop "
            f'trying processes, pass parallel="threads" (or "off"), or set '
            f"the {ENV_VAR} environment variable to threads or off."
        )
        mode = "threads"
    if mode == "threads":
        return thread_map(func, items, chunksize=1, desc=desc, leave=leave)
    return [func(item) for item in tqdm(items, desc=desc, leave=leave)]
