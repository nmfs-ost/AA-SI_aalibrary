"""Threads, processes or one at a time (issue #30).

Everything is offline: the bucket is a fake held in memory. The scripts run
in a new Python with the "spawn" start method, which is what Windows always
uses, so the failures in the issue happen here on any system.
"""

from __future__ import annotations

import base64
import os
import subprocess
import sys
import textwrap
from concurrent.futures.process import BrokenProcessPool
from pathlib import Path

import google_crc32c
import pytest

import aalibrary
from aalibrary.utils import parallel
from aalibrary.utils.parallel import (
    MODES,
    parallel_mode,
    run_in_parallel,
    why_processes_cannot_run,
)

SRC = str(Path(aalibrary.__file__).resolve().parents[1])


# ------------------------------------------------------ choosing the way
def test_threads_unless_told_otherwise(monkeypatch):
    monkeypatch.delenv("AALIBRARY_PARALLEL", raising=False)
    assert parallel_mode() == "threads"
    assert parallel_mode(None) == "threads"


@pytest.mark.parametrize(
    "given, mode",
    [
        ("threads", "threads"),
        ("processes", "processes"),
        ("off", "off"),
        (" OFF ", "off"),
        (False, "off"),
        (True, "threads"),
        ("multiprocessing", "processes"),
        ("multithreading", "threads"),
        ("serial", "off"),
        ("0", "off"),
    ],
)
def test_the_ways_it_can_be_given(given, mode):
    assert parallel_mode(given) == mode


def test_a_computer_can_be_set_to_off(monkeypatch):
    monkeypatch.setenv("AALIBRARY_PARALLEL", "off")
    assert parallel_mode() == "off"
    assert parallel_mode("threads") == "threads"  # given beats the setting


def test_a_wrong_value_says_what_is_allowed(monkeypatch):
    with pytest.raises(ValueError, match="threads"):
        parallel_mode("fast")
    monkeypatch.setenv("AALIBRARY_PARALLEL", "fast")
    with pytest.raises(ValueError, match="AALIBRARY_PARALLEL"):
        parallel_mode()


# ------------------------------------------------------------ the results
@pytest.mark.parametrize("mode", MODES)
def test_results_come_back_in_order(mode):
    assert run_in_parallel(abs, range(-20, 0), parallel=mode) == list(
        range(20, 0, -1)
    )
    assert run_in_parallel(abs, [], parallel=mode) == []


def test_an_error_in_the_work_itself_is_raised_not_hidden(tmp_path, capsys):
    missing = str(tmp_path / "missing.raw")
    with pytest.raises(FileNotFoundError):
        run_in_parallel(os.stat, [missing], parallel="processes")
    assert "NOTE" not in capsys.readouterr().out


def test_a_broken_process_pool_falls_back_to_threads(monkeypatch, capsys):
    def broken(*args, **kwargs):
        raise BrokenProcessPool("a worker died")

    monkeypatch.setattr(parallel, "process_map", broken)
    monkeypatch.setattr(parallel, "why_processes_cannot_run", lambda: None)
    assert run_in_parallel(abs, [-1, -2], parallel="processes") == [1, 2]
    assert "worker processes failed" in capsys.readouterr().out


def test_no_spec_means_no_processes(monkeypatch):
    # What Spyder (and some other consoles) do: the AttributeError in #30.
    class Main:
        pass

    monkeypatch.setitem(sys.modules, "__main__", Main())
    assert "__spec__" in why_processes_cannot_run()


# ------------------------------------------- scripts, the way Windows runs
def _run(tmp_path, code, name="script.py"):
    script = tmp_path / name
    script.write_text(textwrap.dedent(code))
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([SRC, str(tmp_path)]))
    env.pop("AALIBRARY_PARALLEL", None)
    result = subprocess.run(
        [sys.executable, str(script)],
        check=False,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    return result.returncode, result.stdout + result.stderr


SPAWN = """
import multiprocessing, os
multiprocessing.set_start_method("spawn", force=True)  # as on Windows
from aalibrary.utils.parallel import run_in_parallel
"""


def test_a_script_without_a_main_guard_uses_threads(tmp_path):
    code, out = _run(
        tmp_path,
        SPAWN + """
print("script ran")
print(run_in_parallel(abs, [-1, -2, -3], parallel="processes"))
""",
    )
    assert code == 0, out
    assert "[1, 2, 3]" in out
    assert "isn't run under `if __name__" in out
    assert out.count("script ran") == 1  # no worker ran the script again


def test_a_script_with_a_main_guard_uses_processes(tmp_path):
    (tmp_path / "work.py").write_text(
        "import os\n\ndef pid(_):\n    return os.getpid()\n"
    )
    code, out = _run(
        tmp_path,
        SPAWN + """
from work import pid

if __name__ == "__main__":
    pids = run_in_parallel(pid, range(4), parallel="processes")
    print("other processes:", os.getpid() not in pids)
""",
    )
    assert code == 0, out
    assert "other processes: True" in out
    assert "NOTE" not in out


def test_a_console_without_spec_uses_threads(tmp_path):
    code, out = _run(
        tmp_path,
        SPAWN + """
import sys
del sys.modules["__main__"].__spec__   # as Spyder runs code
print(run_in_parallel(abs, [-4, -5], parallel="processes"))
""",
    )
    assert code == 0, out
    assert "[4, 5]" in out
    assert "__spec__" in out


# ----------------------------------------- LocalSurvey.verify_gcp_uploads
def _crc32c(data: bytes) -> str:
    c = google_crc32c.Checksum()
    c.update(data)
    return base64.b64encode(c.digest()).decode()


class FakeBlob:
    def __init__(self, data):
        self.crc32c = _crc32c(data)

    def exists(self):
        return True


class FakeBucket:
    name = "fake-bucket"

    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def get_blob(self, name):
        data = self.objects.get(name)
        return None if data is None else FakeBlob(data)


@pytest.fixture
def survey_and_bucket(tmp_path):
    """Three .idx files: one uploaded, one uploaded wrongly, one missing."""
    from aalibrary.survey import LocalSurvey

    folder = tmp_path / "DX2301"
    folder.mkdir()
    for i, name in enumerate(("good", "changed", "missing")):
        (folder / f"D20231017-T21112{i}.idx").write_bytes(name.encode() * 100)
    bucket = FakeBucket()
    s = LocalSurvey(
        survey_directory_path=str(folder),
        ship_name="Henry B. Bigelow",
        survey_name="DX2301",
        echosounder="EK80",
        data_source="HDD",
        gcp_bucket=bucket,
        gcp_bucket_name=bucket.name,
    )
    for path, info in s.all_file_paths_in_directory.items():
        data = Path(path).read_bytes()
        if data.startswith(b"good"):
            bucket.objects[info["gcp_storage_bucket_location"]] = data
        elif data.startswith(b"changed"):
            bucket.objects[info["gcp_storage_bucket_location"]] = b"other"
    return s, bucket


@pytest.mark.parametrize("mode", MODES)
def test_verify_finds_the_same_either_way(survey_and_bucket, capsys, mode):
    s, _ = survey_and_bucket
    s.verify_gcp_uploads(parallel=mode)
    out = capsys.readouterr().out
    assert "Files uploaded correctly: 1" in out
    assert "Files uploaded incorrectly: 1" in out
    assert "Files not uploaded: 1" in out
    assert len(s.missing_or_incorrectly_uploaded_files) == 2


def test_off_runs_nothing_in_parallel(survey_and_bucket, monkeypatch, capsys):
    def no(*args, **kwargs):
        raise AssertionError("nothing should run in parallel")

    monkeypatch.setattr(parallel, "thread_map", no)
    monkeypatch.setattr(parallel, "process_map", no)
    s, _ = survey_and_bucket
    s.parallel = "off"  # as LocalSurvey(..., parallel="off") sets it
    s.verify_gcp_uploads()
    assert "Files uploaded correctly: 1" in capsys.readouterr().out


def test_each_run_lists_only_what_it_found(survey_and_bucket, capsys):
    s, bucket = survey_and_bucket
    s.verify_gcp_uploads()
    for path, info in s.all_file_paths_in_directory.items():
        bucket.objects[info["gcp_storage_bucket_location"]] = Path(
            path
        ).read_bytes()  # every file fixed in the bucket
    s.verify_gcp_uploads()
    assert "Files uploaded correctly: 3" in capsys.readouterr().out
    assert s.missing_or_incorrectly_uploaded_files == set()


def test_the_script_from_the_issue_works_as_windows_runs_it(tmp_path):
    """Issue #30: a plain script (no `if __name__ == "__main__":`), spawn
    as on Windows, verify with the defaults. It used to fail."""
    folder = tmp_path / "DX2301"
    folder.mkdir()
    (folder / "D20231017-T211129.idx").write_bytes(b"idx" * 1000)
    (tmp_path / "fakebucket.py").write_text(textwrap.dedent("""
            import base64, google_crc32c

            class Blob:
                def __init__(self, data):
                    c = google_crc32c.Checksum()
                    c.update(data)
                    self.crc32c = base64.b64encode(c.digest()).decode()

                def exists(self):
                    return True

            class Bucket:
                name = "fake-bucket"
                objects = {}

                def get_blob(self, name):
                    data = self.objects.get(name)
                    return None if data is None else Blob(data)
            """))
    code, out = _run(
        tmp_path,
        f"""
import multiprocessing
multiprocessing.set_start_method("spawn", force=True)  # as on Windows
from pathlib import Path
from aalibrary.survey import LocalSurvey
from fakebucket import Bucket

local_survey = LocalSurvey(
    survey_directory_path={str(folder)!r},
    ship_name="Henry B. Bigelow",
    survey_name="DX2301",
    echosounder="EK80",
    data_source="HDD",
    gcp_bucket=Bucket(),
    gcp_bucket_name="fake-bucket",
)
for path, info in local_survey.all_file_paths_in_directory.items():
    Bucket.objects[info["gcp_storage_bucket_location"]] = Path(
        path
    ).read_bytes()  # the .idx file is also in GCP, as in the issue
local_survey.verify_gcp_uploads(reupload_incorrectly_uploaded_files=True)
""",
        name="mike.py",
    )
    assert code == 0, out
    assert "Files uploaded correctly: 1" in out
    assert out.count("ANALYZING DIRECTORY") == 1  # the script ran once
    assert "Traceback" not in out
