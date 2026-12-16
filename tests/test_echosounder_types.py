"""aalibrary.echosounder_types (issue #27).

Offline: the .raw files are small synthetic ones (an EK60-style file from
aalibrary.utils.ek60_synth; an EK80-style first datagram built here).
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from aalibrary import echosounder_types as et
from aalibrary.utils.ek60_synth import write_ek60_raw


@pytest.fixture(autouse=True)
def fresh_registry(monkeypatch):
    """Each test starts from the built-in types, with no JSON file named."""
    monkeypatch.delenv(et.ENV_VARIABLE, raising=False)
    monkeypatch.setattr(et, "_types", {})
    monkeypatch.setattr(et, "_loaded_from_env", False)


def _ek80_raw(path: Path, application: str = "EK80") -> Path:
    """A .raw file whose first datagram is an EK80-style XML0 configuration."""
    xml = (
        f'<Configuration><Header ApplicationName="{application}" '
        'Version="21.15.1.0" FileFormatVersion="1.21"/>'
        "<Transceivers/></Configuration>"
    ).encode()
    stamp = int(
        (
            dt.datetime(2023, 10, 17, 21, 11, 29, tzinfo=dt.UTC)
            - dt.datetime(1601, 1, 1, tzinfo=dt.UTC)
        ).total_seconds()
        * 1e7
    )
    body = b"XML0" + stamp.to_bytes(8, "little") + xml
    framed = (
        len(body).to_bytes(4, "little")
        + body
        + len(body).to_bytes(4, "little")
    )
    path.write_bytes(framed + b"\x00" * 64)  # more datagrams would follow
    return path


# -------------------------------------------- the issue's list and functions
def test_the_types_from_the_issue():
    assert et.active_acoustic_data_types() == {
        "EX": [".raw", ".idx", ".bot"],
        "EK500": ["-Data", "-Info", "-Ping", "-Vlog"],
        "EK5": [".ek5"],
        "DAT": [".dat"],
        "DIDSON": [".ddf"],
    }
    assert et.echosounder_types()["EX"].models == (
        "EK60",
        "EK80",
        "ES60",
        "ES70",
        "ES80",
    )


@pytest.mark.parametrize(
    "name, kind",
    [
        ("D20231017-T211129.raw", "EX"),
        ("D20231017-T211129.idx", "EX"),
        ("D20231017-T211129.bot", "EX"),
        ("D20231017-T211129.RAW", "EX"),  # any case
        ("L0012-D20010703-T102030-Data", "EK500"),
        ("L0012-D20010703-T102030-vlog", "EK500"),
        ("survey.ek5", "EK5"),
        ("file.dat", "DAT"),
        ("2019-05-01_120000.ddf", "DIDSON"),
    ],
)
def test_data_files_are_recognized(name, kind):
    assert et.is_active_acoustic_data_file(name)
    assert et.echosounder_type_of(name).name == kind


@pytest.mark.parametrize(
    "name",
    [
        "D20231017-T211129.raw.evi",  # Echoview's index of a .raw file
        "D20231017-T211129.nc",
        "notes.txt",
        "xraw",  # the issue's regex read "." as any character: "xraw" matched
        "rawdata.csv",
        "",
    ],
)
def test_other_files_are_not(name):
    assert not et.is_active_acoustic_data_file(name)
    assert et.echosounder_type_of(name) is None


def test_str_and_path_both_work(tmp_path):
    # The issue's version converted a str to a Path into another variable, so
    # a str was never checked as a path.
    for value in (
        "C:/data/DX2301/EK80/D20231017-T211129.raw",
        Path("/data/DX2301/EK80/D20231017-T211129.raw"),
    ):
        assert et.is_active_acoustic_data_file(value)
    # Only the name counts: a folder called "something.raw" doesn't make a
    # file in it data.
    assert not et.is_active_acoustic_data_file("/data/run.raw/notes.txt")


def test_verbose_says_what_it_decided(capsys):
    et.is_active_acoustic_data_file("D20231017-T211129.raw", v=True)
    et.is_active_acoustic_data_file("notes.txt", v=True)
    out = capsys.readouterr().out
    assert "D20231017-T211129.raw is an active acoustic data file (EX)" in out
    assert "notes.txt is not an active acoustic data file" in out
    # As in the upload loop from issue #25 (v=None): no output.
    assert et.is_active_acoustic_data_file("D20231017-T211129.raw", v=None)
    assert capsys.readouterr().out == ""


def test_an_echosounders_file_types():
    assert et.file_types_for("EK80") == [".raw", ".idx", ".bot"]
    assert et.file_types_for("er60") == [
        ".raw",
        ".idx",
        ".bot",
    ]  # EK60's software
    assert et.file_types_for("EK500") == ["-Data", "-Info", "-Ping", "-Vlog"]
    assert et.file_types_for("UNKNOWN") == []


# ------------------------------------------------- adding systems later
def test_a_new_system_can_be_added_in_python():
    added = et.register_echosounder_type(
        "ZUNIBAL",
        ["zsr", ".ZSR2"],
        models=["ZSR"],
        description="Zunibal buoys",
    )
    assert added.suffixes == (".zsr", ".ZSR2")  # "zsr" means ".zsr"
    assert et.is_active_acoustic_data_file("buoy_0001.zsr")
    assert et.echosounder_type_of("buoy_0001.zsr2").name == "ZUNIBAL"
    assert et.file_types_for("ZSR") == [".zsr", ".ZSR2"]


def test_a_built_in_type_isnt_replaced_by_mistake():
    with pytest.raises(ValueError, match="replace=True"):
        et.register_echosounder_type("EX", [".raw"])
    et.register_echosounder_type(
        "EX", [".raw", ".idx", ".bot", ".xyz"], replace=True
    )
    assert et.is_active_acoustic_data_file("D20231017-T211129.xyz")


@pytest.mark.parametrize("bad", [[], [""], ["  "]])
def test_an_empty_ending_is_refused(bad):
    # An empty ending would make every file "data".
    with pytest.raises(ValueError):
        et.register_echosounder_type("BAD", bad)


def test_a_json_file_adds_systems(tmp_path, monkeypatch):
    extra = tmp_path / "echosounder_types.json"
    extra.write_text(
        json.dumps(
            {
                "ZUNIBAL": {
                    "suffixes": [".zsr"],
                    "models": ["ZSR"],
                    "description": "buoys",
                },
                "ARIS": [".aris"],
            }
        )
    )
    monkeypatch.setenv(et.ENV_VARIABLE, str(extra))
    types = et.active_acoustic_data_types()
    assert types["ZUNIBAL"] == [".zsr"] and types["ARIS"] == [".aris"]
    assert types["EX"] == [".raw", ".idx", ".bot"]  # the built-ins stay
    assert et.is_active_acoustic_data_file("pass_0001.aris")


def test_a_json_file_that_isnt_a_list_of_types_is_refused(tmp_path):
    bad = tmp_path / "bad.json"
    bad.write_text("[1, 2]")
    with pytest.raises(ValueError, match="JSON object"):
        et.load_echosounder_types(bad)


# --------------------------------------- which model recorded a .raw file
def test_an_ek60_file_names_its_sounder(tmp_path):
    raw = tmp_path / "D20160703-T060000.raw"
    write_ek60_raw(raw, n_pings=2)  # its CON0 says "ER60", the EK60's software
    assert et.detect_model(raw) == "EK60"


@pytest.mark.parametrize("application", ["EK80", "ES80"])
def test_an_ek80_style_file_names_its_application(tmp_path, application):
    raw = _ek80_raw(tmp_path / "D20231017-T211129.raw", application)
    assert et.detect_model(raw) == application


def test_a_file_that_isnt_raw_data_names_nothing(tmp_path):
    for content in (
        b"",
        b"\x00\x00",
        b"not a raw file at all",
        b"\xff\xff\xff\x7f" + b"x" * 20,
    ):
        path = tmp_path / "x.raw"
        path.write_bytes(content)
        assert et.detect_model(path) is None
    assert et.detect_model(tmp_path / "missing.raw") is None


def test_check_echosounder(tmp_path):
    ek60 = tmp_path / "D20160703-T060000.raw"
    write_ek60_raw(ek60, n_pings=2)
    ek80 = _ek80_raw(tmp_path / "D20231017-T211129.raw")

    assert et.check_echosounder(ek60, "EK60").ok
    assert et.check_echosounder(ek80, "ek80").ok
    # Filed under the wrong model: the file says otherwise.
    wrong = et.check_echosounder(ek80, "EK60")
    assert not wrong.ok and wrong.detected == "EK80"
    assert "recorded by EK80, not EK60" in wrong.problems[0]
    # A model that doesn't write .raw files.
    didson = et.check_echosounder(ek80, "DIDSON")
    assert (
        "comes from EK60, EK80, ES60, ES70, ES80, not DIDSON"
        in didson.problems[0]
    )
    # .idx/.bot: by name only (they don't name the sounder).
    assert et.check_echosounder(tmp_path / "D20231017-T211129.idx", "ES70").ok
    # Not a data file at all.
    assert not et.check_echosounder(tmp_path / "notes.txt", "EK80").ok


def test_a_broken_json_file_says_which_file(tmp_path, monkeypatch):
    broken = tmp_path / "types.json"
    broken.write_text("{not json")
    monkeypatch.setenv(et.ENV_VARIABLE, str(broken))
    with pytest.raises(ValueError, match="AALIBRARY_ECHOSOUNDER_TYPES="):
        et.is_active_acoustic_data_file("x.raw")
