"""Which files are active acoustic data, and which echosounder wrote them.

Issue #27. Each *echosounder type* names a kind of data file by the endings
of its file names, and lists the echosounder models that write it::

    >>> from aalibrary.echosounder_types import (
    ...     active_acoustic_data_types, is_active_acoustic_data_file)
    >>> is_active_acoustic_data_file("D20231017-T211129.raw")
    True
    >>> active_acoustic_data_types()["EX"]
    ['.raw', '.idx', '.bot']

Several Kongsberg/Simrad models write the same ".raw" files (the "EX" type:
EK60, EK80, ES60, ES70, ES80), so a file's name doesn't say which one wrote
it. The file does: its first datagram names the sounder (an EK60-style file's
configuration holds the sounder name, an EK80-style file's holds the name of
the application that recorded it). `detect_model` reads it, and
`check_echosounder` compares it with the echosounder an uploader gives, so
"EX" files can be checked before they are filed under a model.

The list holds the systems in use today and is meant to grow. To add one
without changing aalibrary:

* in Python: ``register_echosounder_type("ZUNIBAL", [".xyz"], models=["ZSR"])``;
* or in a JSON file named by the ``AALIBRARY_ECHOSOUNDER_TYPES`` environment
  variable, read when this module is first used (see `load_echosounder_types`
  for the format).
"""

from __future__ import annotations

import json
import os
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path

#: The environment variable naming a JSON file of extra echosounder types.
ENV_VARIABLE = "AALIBRARY_ECHOSOUNDER_TYPES"


@dataclass(frozen=True)
class EchosounderType:
    """A kind of active acoustic data file.

    Attributes:
        name (str): The type's name, e.g. "EX" or "DIDSON".
        suffixes (tuple[str, ...]): How the files' names end, e.g. ".raw" or
            "-Data" (compared without regard to case).
        models (tuple[str, ...]): The echosounder models that write these
            files. Empty when it isn't known.
        description (str): A line about the type, for people.
    """

    name: str
    suffixes: tuple[str, ...]
    models: tuple[str, ...] = ()
    description: str = ""

    def matches(self, file_name: str) -> str | None:
        """The suffix `file_name` ends with (the longest), or None."""
        lowered = file_name.lower()
        found = [s for s in self.suffixes if lowered.endswith(s.lower())]
        return max(found, key=len) if found else None


# The types aalibrary knows, from issue #27. Kongsberg/Simrad's ".raw" family
# is "EX": several models write it, and the provider says which (or
# `detect_model` reads it from the file).
_BUILT_IN = (
    EchosounderType(
        "EX",
        (".raw", ".idx", ".bot"),
        ("EK60", "EK80", "ES60", "ES70", "ES80"),
        "Kongsberg/Simrad EK and ES echosounders: raw data (.raw), "
        "index (.idx) and bottom (.bot) files.",
    ),
    EchosounderType(
        "EK500",
        ("-Data", "-Info", "-Ping", "-Vlog"),
        ("EK500",),
        "Simrad EK500 telegram files.",
    ),
    EchosounderType("EK5", (".ek5",), (), "EK5 data files (.ek5)."),
    EchosounderType("DAT", (".dat",), (), "Data files ending .dat."),
    EchosounderType(
        "DIDSON",
        (".ddf",),
        ("DIDSON",),
        "Sound Metrics DIDSON imaging sonar files.",
    ),
)

#: What a file's first datagram may call an echosounder, and the model name
#: aalibrary uses for it (ER60 is the EK60's recording software).
MODEL_ALIASES = {"ER60": "EK60"}

_types: dict[str, EchosounderType] = {}
_loaded_from_env = False


def _registry() -> dict[str, EchosounderType]:
    global _loaded_from_env
    if not _types:
        _types.update({t.name: t for t in _BUILT_IN})
    if not _loaded_from_env:
        _loaded_from_env = True
        path = os.environ.get(ENV_VARIABLE, "").strip()
        if path:
            try:
                load_echosounder_types(path)
            except (OSError, ValueError) as exc:
                raise ValueError(
                    f"The echosounder types in {ENV_VARIABLE}={path} can't be "
                    f"read: {exc}"
                ) from exc
    return _types


def _clean_suffixes(suffixes) -> tuple[str, ...]:
    if isinstance(suffixes, str):
        suffixes = [suffixes]
    cleaned = []
    for suffix in suffixes:
        text = str(suffix).strip()
        if not text:
            raise ValueError(
                "An empty file name ending would match every file."
            )
        if not text.startswith((".", "-", "_")):
            text = "." + text  # "raw" means ".raw"
        if text not in cleaned:
            cleaned.append(text)
    if not cleaned:
        raise ValueError(
            "An echosounder type needs at least one file name ending."
        )
    return tuple(cleaned)


def register_echosounder_type(
    name: str,
    suffixes,
    models=(),
    description: str = "",
    replace: bool = False,
) -> EchosounderType:
    """Adds a kind of active acoustic data file, for this Python session.

    Args:
        name (str): Required. The type's name, e.g. "ZUNIBAL".
        suffixes (str | list[str]): Required. How the files' names end, e.g.
            [".raw", ".idx"] or "-Data". "raw" is read as ".raw".
        models (list[str], optional): The echosounder models that write these
            files. Defaults to none (unknown).
        description (str, optional): A line about the type. Defaults to "".
        replace (bool, optional): Replace a type of the same name. Defaults to
            False, which refuses, so a built-in type isn't changed by mistake.

    Returns:
        EchosounderType: The type as registered.
    """
    name = str(name).strip()
    if not name:
        raise ValueError("An echosounder type needs a name.")
    registry = _registry()
    if name in registry and not replace:
        raise ValueError(
            f"There is already an echosounder type {name!r}; pass replace=True "
            "to replace it."
        )
    if isinstance(models, str):
        models = [models]
    added = EchosounderType(
        name,
        _clean_suffixes(suffixes),
        tuple(str(m).strip() for m in models if str(m).strip()),
        str(description),
    )
    registry[name] = added
    return added


def load_echosounder_types(
    path, replace: bool = False
) -> list[EchosounderType]:
    """Adds the echosounder types in a JSON file. The file maps each type's
    name to its file name endings, and optionally its models and a
    description::

        {
          "ZUNIBAL": {"suffixes": [".xyz"], "models": ["ZSR"],
                      "description": "Zunibal echosounder buoys"},
          "ARIS": [".aris"]
        }

    Args:
        path (str | Path): Required. The JSON file.
        replace (bool, optional): Replace types of the same name. Defaults to
            False.

    Returns:
        list[EchosounderType]: The types added.
    """
    with open(path, encoding="utf-8") as f:
        entries = json.load(f)
    if not isinstance(entries, dict):  # the file's content, not an argument
        raise ValueError(  # noqa: TRY004
            f"{path}: expected a JSON object of echosounder types."
        )
    added = []
    for name, entry in entries.items():
        if isinstance(entry, dict):
            added.append(
                register_echosounder_type(
                    name,
                    entry.get("suffixes", []),
                    models=entry.get("models", ()),
                    description=entry.get("description", ""),
                    replace=replace,
                )
            )
        else:
            added.append(
                register_echosounder_type(name, entry, replace=replace)
            )
    return added


def echosounder_types() -> dict[str, EchosounderType]:
    """All the echosounder types known now, by name."""
    return dict(_registry())


def active_acoustic_data_types() -> dict[str, list[str]]:
    """Each echosounder type's file name endings, by type name, e.g.
    ``{"EX": [".raw", ".idx", ".bot"], "EK500": ["-Data", ...], ...}``."""
    return {name: list(t.suffixes) for name, t in _registry().items()}


def _name(fname) -> str:
    return Path(os.fspath(fname)).name


def echosounder_type_of(fname) -> EchosounderType | None:
    """The echosounder type of a file, from its name: the type with the
    longest matching ending, or None for a file that isn't active acoustic
    data.

    Args:
        fname (str | Path): Required. The file (only its name is used).
    """
    name = _name(fname)
    best, best_length = None, 0
    for kind in _registry().values():
        suffix = kind.matches(name)
        if suffix and len(suffix) > best_length:
            best, best_length = kind, len(suffix)
    return best


def is_active_acoustic_data_file(fname, v: bool = False) -> bool:
    """Whether a file is active acoustic data, from its name.

    Args:
        fname (str | Path): Required. The file (only its name is used; it
            needn't exist).
        v (bool, optional): Print what was decided. Defaults to False.

    Returns:
        bool: True when the name ends like one of the echosounder types'
            files.
    """
    kind = echosounder_type_of(fname)
    if v:
        if kind is None:
            print(f"{_name(fname)} is not an active acoustic data file.")
        else:
            print(
                f"{_name(fname)} is an active acoustic data file ({kind.name})."
            )
    return kind is not None


def file_types_for(echosounder: str) -> list[str]:
    """The file name endings an echosounder model writes, e.g. "EK80" ->
    [".raw", ".idx", ".bot"]. Empty when no type lists the model."""
    wanted = _model(echosounder)
    endings: list[str] = []
    for kind in _registry().values():
        if wanted in {_model(m) for m in kind.models}:
            endings += [s for s in kind.suffixes if s not in endings]
    return endings


# --------------------------------------------------------------------------- #
# Which model wrote a .raw file
# --------------------------------------------------------------------------- #
_LENGTH = 4
_MAX_FIRST_DATAGRAM = 16 * 1024 * 1024
# A CON0 configuration: type, low/high date, then survey, transect and
# sounder names of 128 bytes each.
_CON0_SOUNDER = slice(4 + 8 + 128 + 128, 4 + 8 + 128 + 128 + 128)


def _model(name: str) -> str:
    text = str(name or "").strip().upper()
    return MODEL_ALIASES.get(text, text)


def _first_datagram(fname) -> bytes | None:
    with open(fname, "rb") as f:
        head = f.read(_LENGTH)
        if len(head) < _LENGTH:
            return None
        length = int.from_bytes(head, "little", signed=True)
        if length <= 12 or length > _MAX_FIRST_DATAGRAM:
            return None
        body = f.read(length)
    return body if len(body) == length else None


def detect_model(fname) -> str | None:
    """The echosounder model a Kongsberg/Simrad .raw file says recorded it,
    read from its first datagram (it doesn't read the rest of the file).

    EK60-style files (a CON0 configuration) name the sounder, e.g. "ER60"
    (returned as "EK60", the name aalibrary uses) or "ES70". EK80-style files
    (an XML0 configuration) name the application that recorded them, e.g.
    "EK80" or "ES80".

    Args:
        fname (str | Path): Required. A .raw file on this computer.

    Returns:
        str: The model, or None when the file doesn't say (or isn't a .raw
            file this can read).
    """
    try:
        datagram = _first_datagram(fname)
    except OSError:
        return None
    if not datagram:
        return None
    kind = datagram[:4]
    if kind == b"CON0":
        raw = datagram[_CON0_SOUNDER]
        name = raw.split(b"\x00", 1)[0].decode("ascii", "replace").strip()
        return _model(name) or None
    if kind == b"XML0":
        text = datagram[12:].split(b"\x00", 1)[0].decode("utf-8", "replace")
        try:
            root = ET.fromstring(text)
        except ET.ParseError:
            return None
        if root.tag != "Configuration":
            return None
        header = root.find("Header")
        name = header.get("ApplicationName", "") if header is not None else ""
        return _model(name) or None
    return None


@dataclass
class EchosounderCheck:
    """What `check_echosounder` found for one file."""

    file: str
    #: The file's echosounder type, from its name (None: not a data file).
    type: str | None = None
    #: The model the file itself names (.raw files), if it does.
    detected: str | None = None
    #: What doesn't fit, in words. Empty: the file fits the echosounder given.
    problems: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems


def check_echosounder(fname, echosounder: str) -> EchosounderCheck:
    """Whether a file fits the echosounder an uploader says recorded it: its
    type lists that model, and a .raw file doesn't name another one.

    Args:
        fname (str | Path): Required. The file. A .raw file is opened to read
            its first datagram; for other files only the name is used.
        echosounder (str): Required. The model given for it, e.g. "EK80".

    Returns:
        EchosounderCheck: The file's type, the model it names, and the
            problems (none when it fits).
    """
    result = EchosounderCheck(file=os.fspath(fname))
    kind = echosounder_type_of(fname)
    if kind is None:
        result.problems.append(
            f"{_name(fname)} is not an active acoustic data file."
        )
        return result
    result.type = kind.name
    given = _model(echosounder)
    models = {_model(m) for m in kind.models}
    if models and given not in models:
        result.problems.append(
            f"{_name(fname)} is a {kind.name} file, which comes from "
            f"{', '.join(kind.models)}, not {echosounder}."
        )
    if kind.matches(_name(fname)) == ".raw" and os.path.isfile(fname):
        result.detected = detect_model(fname)
        if result.detected and result.detected != given:
            result.problems.append(
                f"{_name(fname)} says it was recorded by {result.detected}, "
                f"not {echosounder}."
            )
    return result
