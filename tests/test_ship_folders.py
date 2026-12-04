"""One folder per ship in the bucket (issue #26).

The bucket is a fake held in memory; nothing reaches Google.
"""

from __future__ import annotations

import pytest

from aalibrary import egress
from aalibrary.utils import cloud_utils, ship_folders

BUCKET = "ggn-nmfs-aa-prod-1-data"
STANDARD = "HDD/Henry_B_Bigelow/DX2301/EK80/test/D20231017-T211129.idx"


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket, self.name = bucket, name

    def exists(self):
        return self.name in self.bucket.objects

    def upload_from_filename(self, filename):
        with open(filename, "rb") as f:
            self.bucket.objects[self.name] = f.read()


class FakeBucket:
    def __init__(self):
        self.name = BUCKET
        self.objects: dict[str, bytes] = {}

    def blob(self, name, chunk_size=None):
        return FakeBlob(self, name)


@pytest.fixture
def bucket(monkeypatch):
    fake = FakeBucket()
    monkeypatch.setattr(
        cloud_utils,
        "setup_gcp_storage_objs",
        lambda *a, **k: (None, fake.name, fake),
    )
    return fake


@pytest.fixture(autouse=True)
def nothing_reported_yet(monkeypatch):
    monkeypatch.setattr(ship_folders, "_reported", set())


@pytest.fixture
def idx(tmp_path):
    folder = tmp_path / "testdata"
    folder.mkdir()
    f = folder / "D20231017-T211129.idx"
    f.write_bytes(b"idx")
    return f


# ------------------------------------------------ the issue's two methods
def test_both_ways_of_calling_it_file_the_ship_in_one_folder(
    bucket, idx, capsys
):
    data_source, ship_name = "HDD", "Henry B. Bigelow"
    survey_name, echosounder_name = "DX2301", "EK80"

    # Method 1: the path built outside the function, as in the issue
    # (str(Path(...)) on Windows gives back slashes).
    typed = (
        f"{BUCKET}\\{data_source}\\{ship_name}\\{survey_name}"
        f"\\{echosounder_name}\\test"
    )
    first = egress.upload_file_to_gcp_storage_bucket(
        file_location=str(idx),
        gcp_storage_bucket_location=typed,
        gcp_bucket=bucket,
    )
    assert first == STANDARD
    assert "filing under the ship folder `Henry_B_Bigelow`" in (
        capsys.readouterr().out
    )

    # Method 2: the function builds the path; a different file this time.
    other = idx.with_name("D20231017-T211342.idx")
    other.write_bytes(b"idx 2")
    second = egress.upload_file_to_gcp_storage_bucket(
        data_source=data_source,
        file_type=other.suffix[1:],
        ship_name=ship_name,
        survey_name=survey_name,
        echosounder=echosounder_name,
        file_location=str(other),
        gcp_bucket=bucket,
    )
    assert second == (
        "HDD/Henry_B_Bigelow/DX2301/EK80/data/raw/D20231017-T211342.idx"
    )
    ships = {path.split("/")[1] for path in bucket.objects}
    assert ships == {"Henry_B_Bigelow"}  # one folder, not two


def test_a_location_can_be_kept_exactly_as_written(bucket, idx, capsys):
    kept = egress.upload_file_to_gcp_storage_bucket(
        file_location=str(idx),
        gcp_storage_bucket_location="HDD/Henry B. Bigelow/DX2301/EK80/test/",
        gcp_bucket=bucket,
        standardize_ship_folder=False,
    )
    assert (
        kept == "HDD/Henry B. Bigelow/DX2301/EK80/test/D20231017-T211129.idx"
    )
    assert "NOTE" not in capsys.readouterr().out


def test_the_change_is_reported_once_per_folder(bucket, tmp_path, capsys):
    for i in range(3):
        f = tmp_path / f"D20231017-T21{i}000.raw"
        f.write_bytes(b"raw")
        egress.upload_file_to_gcp_storage_bucket(
            file_location=str(f),
            gcp_storage_bucket_location="HDD/Henry B. Bigelow/DX2301/EK80/",
            gcp_bucket=bucket,
            verbose=False,
        )
    assert capsys.readouterr().out.count("NOTE: filing under") == 1
    assert len(bucket.objects) == 3


def test_a_standard_location_is_left_alone(bucket, idx, capsys):
    assert (
        egress.upload_file_to_gcp_storage_bucket(
            file_location=str(idx),
            gcp_storage_bucket_location=STANDARD,
            gcp_bucket=bucket,
        )
        == STANDARD
    )
    assert "NOTE" not in capsys.readouterr().out


# ----------------------------------------------- which folder is the ship
@pytest.mark.parametrize(
    "path, expected",
    [
        (
            "HDD/Henry B. Bigelow/DX2301/EK80/data/raw/x.raw",
            "HDD/Henry_B_Bigelow/DX2301/EK80/data/raw/x.raw",
        ),
        # NCEI's spelling, and capitals, become the same one name.
        (
            "NCEI/Henry_B._Bigelow/HB1603/EK60/data/raw/x.raw",
            "NCEI/Henry_B_Bigelow/HB1603/EK60/data/raw/x.raw",
        ),
        (
            "OMAO/REUBEN LASKER/RL2107/EK80/x.raw",
            "OMAO/Reuben_Lasker/RL2107/EK80/x.raw",
        ),
        # Only the ship's folder changes; the survey, echosounder and other
        # folders keep their spelling.
        (
            "TEST/Henry B. Bigelow/My Survey/EK80/odd name/x.raw",
            "TEST/Henry_B_Bigelow/My Survey/EK80/odd name/x.raw",
        ),
    ],
)
def test_the_ship_folder_is_spelled_the_standard_way(path, expected):
    changed, change = ship_folders.standardize_ship_folder(path)
    assert changed == expected
    assert change == (path.split("/")[1], expected.split("/")[1])


@pytest.mark.parametrize(
    "path",
    [
        "HDD/Henry_B_Bigelow/DX2301/EK80/x.raw",  # already standard
        # Not aalibrary's <data source>/<ship>/ layout: left as written.
        "derived_products/jane/Henry_B._Bigelow/HB1603/x.zarr",
        "my test folder/Henry B. Bigelow/x.raw",
        "hdd/Henry B. Bigelow/x.raw",  # not a data source (case matters)
        "HDD/x.raw",  # no ship folder: the file is right under HDD
        "x.raw",
    ],
)
def test_other_paths_are_left_as_they_are(path):
    assert ship_folders.standardize_ship_folder(path) == (path, None)


# ------------------------------------------ building the folder by hand
def test_the_standard_folder_can_be_built_by_hand():
    assert (
        ship_folders.bucket_folder(
            "HDD", "Henry B. Bigelow", "DX2301", "EK80", "test"
        )
        == "HDD/Henry_B_Bigelow/DX2301/EK80/test/"
    )
    assert (
        ship_folders.bucket_folder("NCEI", "Henry_B._Bigelow", "HB1603")
        == "NCEI/Henry_B_Bigelow/HB1603/"
    )
    with pytest.raises(ValueError, match="data_source"):
        ship_folders.bucket_folder("hdd", "Henry B. Bigelow", "DX2301")
    with pytest.raises(ValueError, match="ship name and a survey"):
        ship_folders.bucket_folder("HDD", "...", "DX2301")
