"""One folder name per ship in the storage bucket (issue #26).

aalibrary files a ship's data under one folder name, its normalized name
(``helpers.normalize_ship_name``: "Henry B. Bigelow" -> "Henry_B_Bigelow").
The directory uploaders, LocalSurvey, RawFile, the metadata and the download
functions all use it. A path typed by hand can spell the ship another way
("HDD/Henry B. Bigelow/..."), which would start a second folder for the same
ship. `standardize_ship_folder` spells the ship's folder the standard way in
such a path; `bucket_folder` builds the standard folder to begin with.

The ship's folder is the one after the data source in aalibrary's layout,
``<data source>/<ship>/<survey>/...`` with the data source one of
``config.VALID_DATA_SOURCES`` (NCEI, OMAO, HDD, TEST). Other paths are left
as they are.
"""

from __future__ import annotations

from aalibrary.config import VALID_DATA_SOURCES
from aalibrary.utils.helpers import normalize_ship_name

# Changes already reported in this Python session, so a loop over a folder's
# files reports each change once.
_reported: set[tuple[str, str]] = set()


def standardize_ship_folder(path: str) -> tuple[str, tuple[str, str] | None]:
    """The bucket path with its ship folder spelled the standard way.

    Args:
        path (str): Required. An object path within the bucket, with forward
            slashes and no bucket name, e.g.
            "HDD/Henry B. Bigelow/DX2301/EK80/test/D20231017-T211129.idx".

    Returns:
        tuple: The path (changed or not), and (the folder name as written, the
            standard name) when it was changed, else None. E.g.
            ("HDD/Henry_B_Bigelow/DX2301/EK80/test/D20231017-T211129.idx",
            ("Henry B. Bigelow", "Henry_B_Bigelow")).
    """
    parts = path.split("/")
    # <data source>/<ship>/<at least one more part>: the last part is the file.
    if len(parts) < 3 or parts[0] not in VALID_DATA_SOURCES:
        return path, None
    written = parts[1]
    standard = normalize_ship_name(written)
    if not standard or standard == written:
        return path, None
    parts[1] = standard
    return "/".join(parts), (written, standard)


def report(change: tuple[str, str] | None) -> None:
    """Prints a change `standardize_ship_folder` made, once per session."""
    if change is None or change in _reported:
        return
    _reported.add(change)
    written, standard = change
    print(
        f"NOTE: filing under the ship folder `{standard}` (aalibrary's folder "
        f"name for this ship), not `{written}` as written. To keep it as "
        "written, pass standardize_ship_folder=False."
    )


def bucket_folder(
    data_source: str,
    ship_name: str,
    survey_name: str,
    echosounder: str = "",
    *more: str,
) -> str:
    """The standard folder for a survey's files in the bucket, ending in "/",
    for building a `gcp_storage_bucket_location` by hand.

    Example:
        >>> bucket_folder("HDD", "Henry B. Bigelow", "DX2301", "EK80", "test")
        'HDD/Henry_B_Bigelow/DX2301/EK80/test/'

    Args:
        data_source (str): Required. One of ["NCEI", "OMAO", "HDD", "TEST"].
        ship_name (str): Required. The ship's name, written any way.
        survey_name (str): Required. The survey name/identifier.
        echosounder (str, optional): The echosounder, e.g. "EK80". Defaults
            to "": none.
        *more (str): Any further folders, e.g. "test".

    Returns:
        str: The folder, e.g. "HDD/Henry_B_Bigelow/DX2301/EK80/".
    """
    if data_source not in VALID_DATA_SOURCES:
        raise ValueError(
            f"data_source must be one of {VALID_DATA_SOURCES}, not "
            f"{data_source!r}."
        )
    ship = normalize_ship_name(ship_name)
    if not ship or not survey_name:
        raise ValueError("A ship name and a survey name are needed.")
    parts = [data_source, ship, survey_name, echosounder, *more]
    return "/".join(p.strip("/") for p in parts if p and p.strip("/")) + "/"
