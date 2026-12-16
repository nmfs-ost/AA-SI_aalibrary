"""This file contains functions that have to do with the metadata DB that
resides in BigQuery."""

import sys
import os
from datetime import datetime, timezone, timedelta
import logging
import json

import boto3
from google.cloud import bigquery
from google.oauth2.credentials import Credentials
import numpy as np
import pandas as pd
import pandas_gbq

import echopype

# For pytests-sake
if __package__ is None or __package__ == "":
    # uses current directory visibility
    import utils
    from raw_file import RawFile
    import config
    from __init__ import __version__ as aalibrary_version

    # from utils import nc_reader
    from utils.ncei_utils import (
        check_if_tugboat_metadata_json_exists_in_survey,
    )
    from utils.cloud_utils import (
        setup_gcp_storage_objs,
        upload_file_to_gcp_bucket,
    )
    from aalibrary.utils.helpers import (
        parse_correct_gcp_storage_bucket_location,
        normalize_ship_name,
        get_current_gcp_user_email,
    )
else:
    # uses current package visibility
    from aalibrary import utils
    from aalibrary.raw_file import RawFile
    from aalibrary import config
    from aalibrary.__init__ import __version__ as aalibrary_version

    # from aalibrary.utils import nc_reader
    from aalibrary.utils.ncei_utils import (
        check_if_tugboat_metadata_json_exists_in_survey,
    )
    from aalibrary.utils.cloud_utils import (
        setup_gcp_storage_objs,
        upload_file_to_gcp_bucket,
    )
    from aalibrary.utils.helpers import (
        parse_correct_gcp_storage_bucket_location,
        normalize_ship_name,
        get_current_gcp_user_email,
    )


# The BigQuery tables (dataset.table, in the configured project) that hold the
# metadata rows the upload functions add.
RAW_FILE_METADATA_TABLE = "metadata.aalibrary_file_metadata"
NETCDF_FILE_METADATA_TABLE = "metadata.aalibrary_netcdf_metadata"
DERIVED_FILE_METADATA_TABLE = "metadata.aalibrary_derived_file_metadata"

# Adding rows needs this on the table (BigQuery Data Editor has it).
_WRITE_PERMISSION = "bigquery.tables.updateData"

_log = logging.getLogger(__name__)


def check_metadata_write_access(
    tables=(RAW_FILE_METADATA_TABLE,), project_id: str | None = None
):
    """Asks BigQuery whether your account (your application-default
    credentials) can add rows to the metadata tables. Nothing is written.

    Args:
        tables (Iterable[str], optional): "dataset.table" names. Defaults to
            the .raw file metadata table.
        project_id (str, optional): The GCP project. Defaults to the one
            aalibrary is configured for.

    Returns:
        str: A sentence saying which table can't be written, or None when all
            can (or when BigQuery couldn't be asked; the write itself will
            then tell).
    """
    project_id = project_id or config.get_current_gcp_project_id()
    try:
        client = bigquery.Client(project=project_id)
    except Exception as e:  # noqa: BLE001 - whatever the reason, it can't tell
        _log.warning("Couldn't ask BigQuery about access: %s", e)
        return None
    refused = []
    for table in tables:
        try:
            response = client.test_iam_permissions(
                f"{project_id}.{table}", [_WRITE_PERMISSION]
            )
        except Exception as e:  # noqa: BLE001 - it can't tell
            _log.warning(
                "Couldn't ask BigQuery about access to %s: %s", table, e
            )
            continue
        if _WRITE_PERMISSION not in (response or {}).get("permissions", []):
            refused.append(f"{project_id}:{table}")
    if not refused:
        return None
    dataset = refused[0].split(".")[0]
    return (
        "Your Google account can't add rows to the BigQuery metadata "
        f"table{'s' if len(refused) > 1 else ''} {', '.join(refused)} (it "
        f"lacks {_WRITE_PERMISSION} on dataset {dataset}, or the table "
        "doesn't exist), so the files' metadata can't be recorded."
    )


def metadata_already_recorded(
    gcp_uris, table: str, project_id: str | None = None
):
    """Which of these bucket paths already have a row in a metadata table.

    Args:
        gcp_uris (Iterable[str]): Object paths within the bucket (the GCP_URI
            column).
        table (str): The "dataset.table" name.
        project_id (str, optional): The GCP project. Defaults to the one
            aalibrary is configured for.

    Returns:
        set: The paths that have a row, or None if BigQuery couldn't be asked.
    """
    uris = sorted({uri for uri in gcp_uris if uri})
    if not uris:
        return set()
    project_id = project_id or config.get_current_gcp_project_id()
    try:
        client = bigquery.Client(project=project_id)
        job = client.query(
            f"SELECT DISTINCT GCP_URI FROM `{project_id}.{table}` "
            "WHERE GCP_URI IN UNNEST(@uris)",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ArrayQueryParameter("uris", "STRING", uris)
                ]
            ),
        )
        return {row["GCP_URI"] for row in job.result()}
    except Exception as e:  # noqa: BLE001 - it can't tell
        _log.warning(
            "Couldn't check which files already have metadata in %s: %s",
            table,
            e,
        )
        return None


def is_permission_error(error: BaseException) -> bool:
    """Whether an error from writing metadata is BigQuery refusing access (a
    403), looking through the errors it was raised from."""
    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if getattr(error, "code", None) == 403:
            return True
        text = str(error)
        if "403" in text and ("ermission" in text or "Access Denied" in text):
            return True
        error = error.__cause__ or error.__context__
    return False


def create_and_upload_metadata_df_for_raw(
    rf: RawFile = None,
    user_email: str = "",
    debug: bool = False,
):
    """Creates a metadata file with appropriate information. Then uploads it
    to the correct table in GCP. Used for .raw files.

    Args:
        rf (RawFile, optional): The RawFile object associated with this file.
            Defaults to None.
        user_email (str, optional): The user email as a string. Defaults to "".
        debug (bool, optional): Whether or not to print debug statements.
            Defaults to False.
    """

    # Create the metadata file to be uploaded.
    # Get the current user's email
    if user_email == "":
        user_name = get_current_gcp_user_email()
        email = user_name.split("@")[0]
    else:
        email = user_email.split("@")[0]

    # get the survey datetime.
    file_datetime = datetime.strptime(
        rf.get_file_datetime_str(), "%Y-%m-%d %H:%M:%S"
    )

    # calculate the deletion datetime
    curr_datetime = datetime.now()
    deletion_datetime = curr_datetime + timedelta(days=90)
    deletion_datetime = deletion_datetime.strftime("%Y-%m-%d %H:%M:%S")

    metadata_json = {
        "FILE_NAME": rf.raw_file_name,
        "DATE_CREATED": datetime.now(timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "UPLOADED_BY": email,
        "AALIBRARY_VERSION": aalibrary_version,
        "ECHOPYPE_VERSION": echopype.__version__,
        "PYTHON_VERSION": sys.version.split(" ")[0],
        "NUMPY_VERSION": np.version.version,
        # maybe just add in echopype's reqs.
        # pip lock file - for current environment
        "NCEI_CRUISE_ID": rf.survey_name,
        "NCEI_URI": rf.raw_file_s3_object_key,
        "GCP_BUCKET_NAME": rf.gcp_bucket_name,
        "GCP_URI": rf.raw_gcp_storage_bucket_location,
        "FILE_DATETIME": file_datetime,
        "FILE_DATETIME_TIMEZONE": rf.file_datetime_timezone,
        "DELETION_DATETIME": deletion_datetime,
        "ICES_CODE": rf.ices_code,
        "SHIP_NAME": rf.ship_name,
        "SURVEY_NAME": rf.survey_name,
        "ECHOSOUNDER": rf.echosounder,
        "EXISTS_IN_NCEI": rf.raw_file_exists_in_ncei,
        "EXISTS_IN_GCP": rf.raw_file_exists_in_gcp,
        "EXISTS_IN_OMAO": rf.raw_file_exists_in_omao,
        "IDX_FILE_NCEI_URI": rf.idx_file_s3_object_key,
        "IDX_FILE_GCP_URI": rf.idx_gcp_storage_bucket_location,
        "IDX_FILE_OMAO_URI": rf.idx_omao_file_path,
        "IDX_FILE_EXISTS_IN_NCEI": rf.idx_file_exists_in_ncei,
        "IDX_FILE_EXISTS_IN_GCP": rf.idx_file_exists_in_gcp,
        "IDX_FILE_EXISTS_IN_OMAO": rf.idx_file_exists_in_omao,
        "BOT_FILE_NCEI_URI": rf.bot_file_s3_object_key,
        "BOT_FILE_GCP_URI": rf.bot_gcp_storage_bucket_location,
        "BOT_FILE_OMAO_URI": rf.bot_omao_file_path,
        "BOT_FILE_EXISTS_IN_NCEI": rf.bot_file_exists_in_ncei,
        "BOT_FILE_EXISTS_IN_GCP": rf.bot_file_exists_in_gcp,
        "BOT_FILE_EXISTS_IN_OMAO": rf.bot_file_exists_in_omao,
        "METADATA_JSON_FILE_GCP_URI": rf.cruise_level_metadata_file_gcp_uri,
        "METADATA_JSON_FILE_NCEI_URI": rf.cruise_level_metadata_json_file_ncei_uri,
        "METADATA_JSON_FILE_EXISTS_IN_GCP": rf.cruise_level_metadata_exists_in_gcp,
        "METADATA_JSON_FILE_EXISTS_IN_NCEI": rf.cruise_level_metadata_json_file_exists_in_ncei,
        "TUGBOAT_METADATA_JSON_SUBMISSION_STATUS": None,  # TODO: add this info if possible in rf object.
        "FM_FILE_TYPE": None,  # TODO: add this info if possible in rf object.
        "TRANSECT": rf.transect_name,
    }

    aalibrary_metadata_df = pd.json_normalize(metadata_json)
    # make sure data types are conserved before upload to BigQuery.
    aalibrary_metadata_df["DATE_CREATED"] = pd.to_datetime(
        aalibrary_metadata_df["DATE_CREATED"], format="%Y-%m-%d %H:%M:%S"
    )
    aalibrary_metadata_df["FILE_DATETIME"] = pd.to_datetime(
        aalibrary_metadata_df["FILE_DATETIME"], format="%Y-%m-%d %H:%M:%S"
    )
    aalibrary_metadata_df["DELETION_DATETIME"] = pd.to_datetime(
        aalibrary_metadata_df["DELETION_DATETIME"], format="%Y-%m-%d %H:%M:%S"
    )

    if debug:
        print(aalibrary_metadata_df)
        logging.debug(aalibrary_metadata_df)

    # Upload to GCP BigQuery
    pandas_gbq.to_gbq(
        dataframe=aalibrary_metadata_df,
        destination_table=RAW_FILE_METADATA_TABLE,
        project_id=config.get_current_gcp_project_id(),
        if_exists="append",
    )

    return


def create_and_upload_metadata_df_for_derived_files(
    file_name: str = "",
    survey_name: str = "",
    gcp_bucket_name: str = "",
    gcp_storage_bucket_location: str = "",
    ices_code: str = "",
    ship_name: str = "",
    echosounder: str = "",
    user_email: str = "",
    file_exists_in_gcp: bool = None,
    access_token: str = None,
    debug: bool = False,
):
    """Creates a metadata file with appropriate information. Then uploads it
    to the correct table in GCP. Used for derived files.

    Args:
        file_name (str, optional): The name of the file. Defaults to "".
        survey_name (str, optional): The survey name associated with this file.
            Defaults to "".
        gcp_bucket_name (str, optional): The GCP bucket name associated with
            this file. Defaults to "".
        gcp_storage_bucket_location (str, optional): The GCP storage bucket
            location associated with this file. Defaults to "".
        ices_code (str, optional): The ICES code associated with this file.
            Defaults to "".
        ship_name (str, optional): The ship name associated with this file.
            Defaults to "".
        echosounder (str, optional): The echosounder associated with this file.
            Defaults to "".
        user_email (str, optional): The user email as a string. Defaults to "".
        file_exists_in_gcp (bool, optional): Whether or not the file exists in
            GCP. Defaults to None.
        access_token (str, optional): The access token used to authenticate
            with GCP.
            Defaults to None, which will use the application default
            credentials (ADC) to authenticate.
        debug (bool, optional): Whether or not to print debug statements.
            Defaults to False.
    """

    # Get the current user's email
    if user_email == "":
        user_name = get_current_gcp_user_email()
        email = user_name
    email = user_email

    # calculate the deletion datetime
    curr_datetime = datetime.now()
    deletion_datetime = curr_datetime + timedelta(days=90)
    deletion_datetime = deletion_datetime.strftime("%Y-%m-%d %H:%M:%S")

    metadata_json = {
        "FILE_NAME": file_name,
        "DATE_CREATED": datetime.now(timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "UPLOADED_BY": email,
        "AALIBRARY_VERSION": aalibrary_version,
        "ECHOPYPE_VERSION": echopype.__version__,
        "PYTHON_VERSION": sys.version.split(" ")[0],
        "NUMPY_VERSION": np.version.version,
        # maybe just add in echopype's reqs.
        # pip lock file - for current environment
        "GCP_BUCKET_NAME": gcp_bucket_name,
        "GCP_URI": gcp_storage_bucket_location,
        "DELETION_DATETIME": deletion_datetime,
        "ICES_CODE": ices_code,
        "SHIP_NAME": ship_name,
        "SURVEY_NAME": survey_name,
        "ECHOSOUNDER": echosounder,
        "EXISTS_IN_GCP": file_exists_in_gcp,
    }

    aalibrary_metadata_df = pd.json_normalize(metadata_json)
    # make sure data types are conserved before upload to BigQuery.
    aalibrary_metadata_df["DATE_CREATED"] = pd.to_datetime(
        aalibrary_metadata_df["DATE_CREATED"], format="%Y-%m-%d %H:%M:%S"
    )
    aalibrary_metadata_df["DELETION_DATETIME"] = pd.to_datetime(
        aalibrary_metadata_df["DELETION_DATETIME"], format="%Y-%m-%d %H:%M:%S"
    )

    if debug:
        print(aalibrary_metadata_df)
        logging.debug(aalibrary_metadata_df)

    if access_token:
        creds = Credentials(token=access_token)
    else:
        creds = None

    # Upload to GCP BigQuery
    pandas_gbq.to_gbq(
        dataframe=aalibrary_metadata_df,
        destination_table=DERIVED_FILE_METADATA_TABLE,
        project_id=config.get_current_gcp_project_id(),
        if_exists="append",
        credentials=creds,
    )

    return


def create_and_upload_metadata_df_for_netcdf(
    rf: RawFile = None,
    user_email: str = "",
    debug: bool = False,
):
    """Creates a metadata file with appropriate information for netcdf files.
    Then uploads it to the correct table in GCP.

    Args:
        rf (RawFile, optional): The RawFile object associated with this file.
            Defaults to None.
        user_email (str, optional): The user email as a string. Defaults to "".
        debug (bool, optional): Whether or not to print debug statements.
            Defaults to False.
    """

    # Get the current user's email
    if user_email == "":
        user_name = get_current_gcp_user_email()
        email = user_name.split("@")[0]
    else:
        email = user_email.split("@")[0]

    # get the survey datetime.
    file_datetime = datetime.strptime(
        rf.get_file_datetime_str(), "%Y-%m-%d %H:%M:%S"
    )

    # calculate the deletion datetime
    curr_datetime = datetime.now()
    deletion_datetime = curr_datetime + timedelta(days=90)
    deletion_datetime = deletion_datetime.strftime("%Y-%m-%d %H:%M:%S")

    metadata_json = {
        "FILE_NAME": rf.netcdf_file_name,
        "DATE_CREATED": datetime.now(timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "UPLOADED_BY": email,
        "ECHOPYPE_VERSION": echopype.__version__,
        "PYTHON_VERSION": sys.version.split(" ")[0],
        "NUMPY_VERSION": np.version.version,
        # maybe just add in echopype's reqs.
        # pip lock file - for current environment
        "NCEI_CRUISE_ID": rf.survey_name,
        "GCP_URI": rf.netcdf_gcp_storage_bucket_location,
        "FILE_DATETIME": file_datetime,
        "DELETION_DATETIME": deletion_datetime,
        "ICES_CODE": rf.ices_code,
    }

    aalibrary_metadata_df = pd.json_normalize(metadata_json)
    # make sure data types are conserved before upload to BigQuery.
    aalibrary_metadata_df["DATE_CREATED"] = pd.to_datetime(
        aalibrary_metadata_df["DATE_CREATED"], format="%Y-%m-%d %H:%M:%S"
    )
    aalibrary_metadata_df["FILE_DATETIME"] = pd.to_datetime(
        aalibrary_metadata_df["FILE_DATETIME"], format="%Y-%m-%d %H:%M:%S"
    )
    aalibrary_metadata_df["DELETION_DATETIME"] = pd.to_datetime(
        aalibrary_metadata_df["DELETION_DATETIME"], format="%Y-%m-%d %H:%M:%S"
    )

    if debug:
        print(aalibrary_metadata_df)
        logging.debug(aalibrary_metadata_df)
    # Upload to GCP BigQuery
    pandas_gbq.to_gbq(
        dataframe=aalibrary_metadata_df,
        destination_table=NETCDF_FILE_METADATA_TABLE,
        project_id=config.get_current_gcp_project_id(),
        if_exists="append",
    )

    return


# TODO: implement this func at an appropriate place.
def upload_ncei_metadata_df_to_bigquery(
    ship_name: str = "",
    survey_name: str = "",
    download_location: str = "",
    s3_bucket: boto3.resource = None,
):
    """Finds the metadata obtained from a survey on NCEI, and uploads it to the
    `ncei_cruise_metadata` database table in bigquery. Also handles for extra
    database entries that are needed, such as uploading to the
    `ncei_instrument_metadata` when necessary.

    Args:
        ship_name (str, optional): The ship name associated with this survey.
            Defaults to "".
        survey_name (str, optional): The survey name/identifier.
            Defaults to "".
        download_location (str, optional): The local download location for the
            file. Defaults to "".
        s3_bucket (boto3.resource, optional): The bucket resource object.
            Defaults to None.
    """

    # This var can either be a string with the file's location, or None.
    metadata_file_exists = check_if_tugboat_metadata_json_exists_in_survey(
        ship_name=ship_name, survey_name=survey_name, s3_bucket=s3_bucket
    )

    if metadata_file_exists:
        # TODO: Download all metadata files to local for download? Even
        # calibration files?
        # Handle for main metadata file for upload to BigQuery.
        s3_bucket.download_file(metadata_file_exists, download_location)
        # Subroutine to parse this file and upload to gcp.
        _parse_and_upload_ncei_survey_level_metadata(
            survey_name=survey_name, file_location=download_location
        )


def _parse_and_upload_ncei_survey_level_metadata(
    survey_name: str = "",
    file_location: str = "",
):
    """Handles upload of NCEI survey-level metadata to the
    `ncei_cruise_metadata` table in bigquery.
    """

    # Load the file as a json object
    with open(file_location, "r", encoding="utf-8") as file:
        file_json = json.load(file)

    # Get all 'metadata_author'
    metadata_author_str = file_json["metadata_author"]["uuid"]
    # Get all 'sponsors'
    sponsors_str = []
    for sponsor_dict in file_json["sponsors"]:
        sponsors_str.append(sponsor_dict["uuid"])
    sponsors_str = ",".join(sponsors_str)
    # Get all 'funders'
    funders_str = []
    for funder_dict in file_json["funders"]:
        funders_str.append(funder_dict["uuid"])
    funders_str = ",".join(funders_str)
    # Get all 'scientists'
    scientists_str = []
    for scientist_dict in file_json["scientists"]:
        scientists_str.append(scientist_dict["uuid"])
    scientists_str = ",".join(scientists_str)
    # Get all 'projects'
    projects_str = ",".join(file_json["projects"])
    # Get all 'instruments'
    instruments_str = []
    for instrument_dict in file_json["instruments"]:
        instruments_str.append(instrument_dict["uuid"])
    instruments_str = ",".join(instruments_str)
    # Get calibration file paths
    calibration_data_path_str = file_json["instruments"][0]["cal_file_path"]
    # Get all 'package_instruments'
    package_instruments_str = []
    for package_instrument_name in file_json["package_instruments"]:
        package_instruments_str.append(
            file_json["package_instruments"][package_instrument_name]["uuid"]
        )
    package_instruments_str = ",".join(package_instruments_str)

    ncei_survey_level_metadata_json = {
        "CRUISE_ID": survey_name,
        "SEGMENT_ID": file_json["segment_id"],
        "PACKAGE_ID": file_json["package_id"],
        "MASTER_RELEASE_DATE": file_json["master_release_date"],
        "SHIP": file_json["ship"],
        "SHIP_UUID": file_json["ship_uuid"],
        "DEPARTURE_PORT": file_json["departure_port"],
        "DEPARTURE_DATE": file_json["departure_date"],
        "ARRIVAL_PORT": file_json["arrival_port"],
        "ARRIVAL_DATE": file_json["arrival_date"],
        "SEA_AREA": file_json["sea_area"],
        "CRUISE_TITLE": file_json["cruise_title"],
        "CRUISE_PURPOSE": file_json["cruise_purpose"],
        "CRUISE_DESCRIPTION": file_json["cruise_description"],
        "METADATA_AUTHOR": metadata_author_str,
        "SPONSORS": sponsors_str,
        "FUNDERS": funders_str,
        "SCIENTISTS": scientists_str,
        "PROJECTS": projects_str,
        "INSTRUMENTS": instruments_str,
        "PACKAGE_INSTRUMENTS": package_instruments_str,
        "CALIBRATION_FILE_PATH": calibration_data_path_str,
    }

    ncei_survey_level_metadata_df = pd.json_normalize(
        ncei_survey_level_metadata_json
    )
    # Upload to GCP BigQuery
    pandas_gbq.to_gbq(
        dataframe=ncei_survey_level_metadata_df,
        destination_table="metadata.ncei_cruise_metadata",
        project_id=config.get_current_gcp_project_id(),
        if_exists="append",
    )

    # Upload the lookup table values for ncei persons
    _parse_and_upload_ncei_persons_metadata(file_json=file_json)


def _parse_and_upload_ncei_persons_metadata(file_json: dict):
    """Gets the persons in the file_json object, and uploads them to the
    correct table in BigQuery.

    Args:
        file_json (dict): The dictionary obtained from reading the survey level
            metadata file.
    """

    ncei_survey_persons = {
        "UUID": file_json["metadata_author"]["uuid"],
        "NAME": file_json["metadata_author"]["name"],
    }
    # Create DataFrame
    ncei_survey_persons_df = pd.json_normalize(ncei_survey_persons)

    subsections_to_cover = ["sponsors", "funders", "scientists"]
    for subsection in subsections_to_cover:
        for sub_dict in file_json[subsection]:
            temp_json = {"UUID": sub_dict["uuid"], "NAME": sub_dict["name"]}
            temp_df = pd.json_normalize(temp_json)
            ncei_survey_persons_df = pd.concat(
                [ncei_survey_persons_df, temp_df], axis=0
            )

    # Get rid of unnecessary duplicates
    ncei_survey_persons_df.drop_duplicates(subset=["UUID"], inplace=True)
    # TODO: Implement uploading only unique ids.
    # Get rid of UUIDs that already exist in the table.
    # qry = "SELECT DISTINCT(UUID) FROM `ggn-nmfs-aa-dev-1.metadata.
    # ncei_persons`"
    # uuids_df = utils.cloud_utils.bq_query_to_pandas(client=)

    # Upload to GCP BigQuery
    pandas_gbq.to_gbq(
        dataframe=ncei_survey_persons,
        destination_table="metadata.ncei_persons",
        project_id=config.get_current_gcp_project_id(),
        if_exists="append",
    )


def get_metadata_in_df_format():
    """Retrieves the metadata associated with all objects in GCP in DataFrame
    format."""
    # TODO:


def get_deletion_datetime_of_file(
    file_name: str = "",
    gcp_project_id: str = config.get_current_gcp_project_id(),
) -> datetime:
    """Gets the DELETION_DATETIME of a file. Returns a datetime object.

    Args:
        file_name (str, optional): The file name. Defaults to "".
        gcp_project_id (str, optional): The GCP project ID.
            Defaults to the current GCP project ID obtained through the config
            module.
    Returns:
        datetime: The DELETION_DATETIME of the file as a datetime object.
    """

    query = f"""SELECT DELETION_DATETIME
    FROM `{gcp_project_id}.metadata.aalibrary_file_metadata`
    WHERE FILE_NAME = '{file_name}'"""
    gcp_bq_client = bigquery.Client(location="US")
    job = gcp_bq_client.query(query)
    file_deletion_datetime = (
        job.result().to_dataframe()["DELETION_DATETIME"].tolist()[0]
    )
    file_deletion_datetime = str(file_deletion_datetime)
    file_deletion_datetime = datetime.strptime(
        file_deletion_datetime, "%Y-%m-%d %H:%M:%S"
    )
    return file_deletion_datetime


def delay_file_deletion(
    file_name: str = "",
    days: int = 0,
    gcp_project_id: str = config.get_current_gcp_project_id(),
):
    """Delays a file's DELETION_DATETIME by the number of days specified.

    Args:
        file_name (str, optional): The unique file name. Defaults to "".
        days (int, optional): The number of days by which to delay the file'
            execution. Defaults to 0.
        gcp_project_id (str, optional): The GCP project ID.
            Defaults to the current GCP project ID obtained through the config
            module.
    """
    # Get the file deletion datetime.
    file_deletion_datetime = get_deletion_datetime_of_file(
        file_name=file_name, gcp_project_id=gcp_project_id
    )
    # Extend it by the number of days specified.
    file_deletion_datetime = file_deletion_datetime + timedelta(days=days)

    query = f"""UPDATE `{gcp_project_id}.metadata.aalibrary_file_metadata`
    SET DELETION_DATETIME = CAST("{str(file_deletion_datetime)}" AS DATETIME)
    WHERE FILE_NAME = '{file_name}' """
    gcp_bq_client = bigquery.Client(location="US")
    try:
        job = gcp_bq_client.query(query)
        job.result()
        print(
            f"File DELETION_DATETIME delayed by {days} day(s) to"
            f" {file_deletion_datetime}"
        )
    except Exception as e:
        print(f"Could not update DELETION_DATETIME due to:\n{e}")
        return


def upload_survey_level_metadata_json_to_gcp(
    ship_name: str = "",
    survey_name: str = "",
    submission_json_file_path: str = "",
    debug: bool = False,
):
    """Uploads the survey level metadata json file to GCP, in the correct
    location.

    Args:
        ship_name (str, optional): The ship name. Defaults to "".
        survey_name (str, optional): The survey name. Defaults to "".
        submission_json_file_path (str, optional): The local file location for
            the submission json file. Defaults to "".
        debug (bool, optional): Whether or not to print debug statements.
    """

    # Normalize the ship name to ensure correct parsing of the bucket location.
    normalized_ship_name = normalize_ship_name(ship_name)

    # Get file name
    if os.sep in submission_json_file_path:
        file_name = submission_json_file_path.split(os.sep)[-1]
    else:
        file_name = submission_json_file_path.split("\\")[-1]

    # Set the GCS connection variables.
    _, _, gcp_bucket = setup_gcp_storage_objs()

    # Parse the correct location for the file.
    gcp_storage_bucket_location = parse_correct_gcp_storage_bucket_location(
        file_name=file_name,
        file_type="json",
        ship_name=normalized_ship_name,
        survey_name=survey_name,
        data_source="HDD",
        is_survey_metadata=True,  # NOTE: It is important to set this to True.
        debug=debug,
    )

    # Upload the file to the correct location.
    upload_file_to_gcp_bucket(
        bucket=gcp_bucket,
        blob_file_path=gcp_storage_bucket_location,
        local_file_path=submission_json_file_path,
        debug=debug,
    )


if __name__ == "__main__":
    gcp_stor_client, gcp_bucket_name, gcp_bucket = (
        utils.cloud_utils.setup_gcp_storage_objs()
    )
    s3_client, s3_resource, s3_bucket = utils.cloud_utils.create_s3_objs()
    rf = RawFile(
        file_name="2107RL_CW-D20210916-T165047.raw",
        file_type="raw",
        ship_name="Reuben_Lasker",
        survey_name="RL2107",
        echosounder="EK80",
        data_source="NCEI",
        file_download_directory="./test_data_dir",
        is_metadata=False,
        debug=True,
        s3_bucket=s3_bucket,
        s3_resource=s3_resource,
        # s3_bucket_name=s3_bucket_name,
        gcp_bucket=gcp_bucket,
        gcp_bucket_name=gcp_bucket_name,
        gcp_stor_client=gcp_stor_client,
    )
    # create_metadata_json(
    #     rf=rf,
    #     debug=True,
    # )
    create_and_upload_metadata_df_for_raw(
        rf=rf,
        debug=True,
    )
    # upload_ncei_metadata_df_to_bigquery(
    #     ship_name="Reuben_Lasker",
    #     survey_name="RL2107",
    #     download_location="RL2107_EK80_WCSD_EK80-metadata.json",
    #     s3_bucket=s3_bucket,
    # )
