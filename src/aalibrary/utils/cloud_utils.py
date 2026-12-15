"""This file contains all utility functions for Active Acoustics."""

import os
import configparser
import sys
import subprocess
import traceback
from typing import List, Tuple
from azure.storage.filedatalake import DataLakeServiceClient
import gcsfs
from google.cloud import bigquery, storage
from google.oauth2.credentials import Credentials
from botocore import UNSIGNED
from botocore.client import Config
import boto3
from azure.storage.blob import BlobServiceClient

# from aalibrary.raw_file import RawFile
from aalibrary.utils import helpers
from aalibrary.utils.helpers import (
    get_netcdf_gcp_location_from_raw_gcp_location,
)
from aalibrary.config import (
    get_current_gcp_project_id,
    get_current_gcp_bucket_name,
    get_current_odl_credentials,
    OCEAN_DATA_LAKE_STORAGE_ACCOUNT_URL,
    set_current_odl_credentials,
)


def setup_gbq_client_objs(
    location: str = "US",
    project_id: str = None,
    access_token: str = None,
    verbose: bool = False,
) -> Tuple[bigquery.Client, gcsfs.GCSFileSystem]:
    """Sets up Google Big Query client objects used to execute queries and
    such.

    Args:
        location (str, optional): The location of the big-query
            tables/database. This is usually set when creating the database in
            big query. Defaults to "US".
        project_id (str, optional): The project id that the big query instance
            belongs to. Defaults to os.environ["AALIBRARY_GCP_PROJECT_ID"]
            which is "ggn-nmfs-aa-dev-1" by default but can be changed via
            `aalibrary.config.use_gcp_prod()`.
        access_token (str, optional): The access token used to authenticate
            with GCP.
            Defaults to None, which will use the application
            default credentials (ADC) to authenticate.
        verbose (bool, optional): Whether or not to notify the user of the
            bucket being created via print statement.

    Returns:
        Tuple: The big query client object, along with an object for the Google
            Cloud Storage file system.
    """
    if project_id is None:
        project_id = os.getenv("AALIBRARY_GCP_PROJECT_ID")

    # Set creds to none if no access token is present.
    if access_token is None:
        creds = None
    else:
        creds = Credentials(token=access_token)

    gcp_bq_client = bigquery.Client(location=location, credentials=creds)

    gcp_gcs_file_system = gcsfs.GCSFileSystem(project=project_id)

    if verbose:
        print(f"Using GCP Project `{project_id}`")

    return gcp_bq_client, gcp_gcs_file_system


def setup_gcp_storage_objs(
    project_id: str = None,
    gcp_bucket_name: str = None,
    access_token: str = None,
    verbose: bool = False,
) -> Tuple[storage.Client, str, storage.Client.bucket]:
    """Sets up Google Cloud Platform storage objects for use in accessing and
    modifying storage buckets.

    Args:
        project_id (str, optional): The project id that the gcp instance
            belongs to. Defaults to os.environ["AALIBRARY_GCP_PROJECT_ID"]
            which is "ggn-nmfs-aa-dev-1" by default but can be changed via
            `aalibrary.config.use_gcp_prod()`.
        gcp_bucket_name (str, optional): The name of the exact bucket you want
            to access. Defaults to os.environ["AALIBRARY_GCP_BUCKET_NAME"]
            which is "ggn-nmfs-aa-dev-1-data" by default but can be changed via
            `aalibrary.config.use_gcp_prod()`.
        access_token (str, optional): The access token used to authenticate
            with GCP.
            Defaults to None, which will use the application
            default credentials (ADC) to authenticate.
        verbose (bool, optional): Whether or not to notify the user of the
            bucket being created via print statement.

    Returns:
        Tuple[storage.Client, str, storage.Client.bucket]: The storage client,
            followed by the GCP bucket name (str) and then the actual bucket
            object itself (which will be executing the commands used in this
            api).
    """
    if project_id is None:
        project_id = os.getenv("AALIBRARY_GCP_PROJECT_ID")
    if gcp_bucket_name is None:
        gcp_bucket_name = os.getenv("AALIBRARY_GCP_BUCKET_NAME")

    # Set creds to none if no access token is present.
    if access_token is None:
        creds = None
    else:
        creds = Credentials(token=access_token)

    gcp_stor_client = storage.Client(project=project_id, credentials=creds)

    gcp_bucket = gcp_stor_client.bucket(gcp_bucket_name)

    if verbose:
        print(
            f"Using GCP Project `{project_id}` and "
            f"GCP Storage Bucket `{gcp_bucket_name}`"
        )

    return (gcp_stor_client, gcp_bucket_name, gcp_bucket)


def run_az_command(args):
    # sys.executable ensures it uses the exact Python environment where azure-cli is installed
    command = [sys.executable, "-m", "azure.cli"] + args

    # Runs the command and streams output directly to your console (important for az login prompts)
    result = subprocess.run(command, check=True)
    return result


def sign_in_to_odl_with_interactive_browser_broker() -> str:
    """Signs in to the Ocean Data Lake (ODL) using the Interactive Browser
    Broker method. This will open a browser window for the user to sign in with
    their credentials. The credentials will be cached as an environment
    variable for future use.
    """

    # Imported here, not at the top of the module: win32gui exists only on
    # Windows and azure.identity.broker is the optional azure-identity-broker
    # package. Importing either at module level breaks every tool that uses
    # cloud_utils (aa-fetch, aa-raw, aa-upload, ...) wherever it's missing.
    from azure.identity.broker import InteractiveBrowserBrokerCredential

    # Get the system window handle based on OS
    if sys.platform == "win32":
        import win32gui

        # Get the handle of the window currently in the foreground
        current_window_handle = win32gui.GetForegroundWindow()
    elif sys.platform == "darwin":  # macOS
        import msal

        # Use MSAL's built-in console window anchor for macOS
        current_window_handle = (
            msal.PublicClientApplication.CONSOLE_WINDOW_HANDLE
        )
    else:
        # Linux defaults to standard browser-based auth, handle isn't required
        current_window_handle = None

    credential = InteractiveBrowserBrokerCredential(
        parent_window_handle=current_window_handle
    )
    # Use the Azure storage scope to get credentials for Azure Blob Storage.
    odl_token = credential.get_token("https://storage.azure.com/.default")
    # Store the credential in an environment variable for future use.
    set_current_odl_credentials(odl_token.token)

    return credential


def get_odl_blob_service_client() -> BlobServiceClient:
    """Returns a BlobServiceClient object for the Ocean Data Lake (ODL) using
    the Interactive Browser Broker method. This will open a browser window for
    the user to sign in with their credentials. The credentials will be cached
    as an environment variable for future use.

    Returns:
        BlobServiceClient: A BlobServiceClient object for the ODL.
    """

    credential = get_current_odl_credentials()

    if (credential is None) or (credential == ""):
        credential = sign_in_to_odl_with_interactive_browser_broker()

    client = BlobServiceClient(
        OCEAN_DATA_LAKE_STORAGE_ACCOUNT_URL,
        credential=credential,
    )
    return client


def get_schema_from_bigquery_table(
    bq_client: bigquery.Client = None,
    gcp_project_id: str = None,
    dataset_name: str = "metadata",
    table_name: str = "",
) -> List[Tuple[str, str]]:
    """Gets the schema of a big query table.

    Args:
        bq_client (bigquery.Client, optional): The big query client
            object. Defaults to None.
        gcp_project_id (str, optional): The project id that the big query
            instance belongs to. Defaults to
            os.environ["AALIBRARY_GCP_PROJECT_ID"] set at runtime.
        dataset_name (str, optional): The name of the dataset you want to get
            the schema for. Defaults to "metadata".
        table_name (str, optional): The name of the table you want to get the
            schema for. Defaults to "".

    Returns:
        List[Tuple[str, str]]: A list of tuples representing the schema of the
        table. Each tuple contains the field name and field type.
    """

    if bq_client is None:
        bq_client, _ = setup_gbq_client_objs()
    if gcp_project_id is None:
        gcp_project_id = get_current_gcp_project_id()

    assert gcp_project_id, "The project ID must be provided."
    assert dataset_name, "Dataset name must be provided."
    assert table_name, "Table name must be provided."

    table = bq_client.get_table(
        f"{gcp_project_id}.{dataset_name}.{table_name}"
    )

    return [(field.name, field.field_type) for field in table.schema]


def upload_file_to_gcp_bucket(
    bucket: storage.Client.bucket = None,
    blob_file_path: str = "",
    local_file_path: str = "",
    debug: bool = False,
):
    """Uploads a file to the blob storage bucket.

    Args:
        bucket (storage.Client.bucket): The bucket object used for uploading.
        blob_file_path (str): The blob's file path.
            Ex. "data/itds/logs/execute_code_files/temp.csv"
            NOTE: This must include the file name as well as the extension.
        local_file_path (str): The local file path you wish to upload to the
            blob.
        debug (bool): Whether or not to print debug statements.
    """

    if not bucket:
        _, _, bucket = setup_gcp_storage_objs()

    blob = bucket.blob(blob_file_path, chunk_size=1024 * 1024 * 1)
    # Upload a new blob
    try:
        blob.upload_from_filename(local_file_path)
        if debug:
            print(f"New data uploaded to {blob.name}")
    except Exception:
        print(traceback.format_exc())
        raise


def create_s3_objs(bucket_name: str = "noaa-wcsd-pds") -> Tuple:
    """Creates the s3 objects needed for using boto3 for a particular bucket.

    Args:
        bucket_name (str, optional): The bucket you want to refer to. The
            default points to the NCEI bucket. Defaults to "noaa-wcsd-pds".

    Returns:
        Tuple: The s3 client (used for certain portions of the boto3 api), the
            s3 resource (newer, more used object for accessing s3 buckets), and
            the actual s3 bucket itself.
    """

    # Setup access to S3 bucket as an anonymous user
    s3_client = boto3.client(
        "s3",
        aws_access_key_id="",
        aws_secret_access_key="",
        config=Config(signature_version=UNSIGNED),
    )
    s3_resource = boto3.resource(
        "s3",
        aws_access_key_id="",
        aws_secret_access_key="",
        config=Config(signature_version=UNSIGNED),
    )

    s3_bucket = s3_resource.Bucket(bucket_name)

    return s3_client, s3_resource, s3_bucket


def count_objects_in_s3_bucket_location(
    prefix: str = "", bucket: boto3.resource = None
) -> int:
    """Counts the number of objects within a bucket location.
    NOTE: This DOES NOT include folders, as those do not count as objects.

    Args:
        prefix (str, optional): The bucket location. Defaults to "".
        bucket (boto3.resource, optional): The bucket resource object.
            Defaults to None.

    Returns:
        int: The count of objects within the location.
    """

    count = sum(1 for _ in bucket.objects.filter(Prefix=prefix).all())
    return count


def count_subdirectories_in_s3_bucket_location(
    prefix: str = "", bucket: boto3.resource = None
) -> int:
    """Counts the number of subdirectories within a bucket location.

    Args:
        prefix (str, optional): The bucket location. Defaults to "".
        bucket (boto3.resource, optional): The bucket resource object.
            Defaults to None.

    Returns:
        int: The count of subdirectories within the location.
    """

    subdirs = set()
    for obj in bucket.objects.filter(Prefix=prefix):
        prefix = "/".join(obj.key.split("/")[:-1])
        if prefix and prefix not in subdirs:
            subdirs.add(prefix)
            # print(prefix + "/")
    return len(subdirs)


def get_subdirectories_in_s3_bucket_location(
    prefix: str = "",
    s3_client: boto3.client = None,
    return_full_paths: bool = False,
    bucket_name: str = "noaa-wcsd-pds",
) -> List[str]:
    """Gets a list of all the subdirectories in a specific bucket location
    (called a prefix). The return can be with full paths (root to folder
    inclusive), or just the folder names.

    Args:
        prefix (str, optional): The bucket folder location. Defaults to "".
        s3_client (boto3.client, optional): The bucket client object.
            Defaults to None.
        return_full_paths (bool, optional): Whether or not you want a full
            path from bucket root to the subdirectory returned. Set to false
            if you only want the subdirectory names listed. Defaults to False.
        bucket_name (str, optional): The bucket name. Defaults to
            "noaa-wcsd-pds".

    Returns:
        List[str]: A list of strings, each being the subdirectory. Whether
            these are full paths or just folder names are specified by the
            `return_full_paths` parameter.
    """
    if not s3_client:
        s3_client, _, _ = create_s3_objs(bucket_name)

    subdirs = set()
    result = s3_client.list_objects(
        Bucket=bucket_name, Prefix=prefix, Delimiter="/"
    )
    for o in result.get("CommonPrefixes"):
        subdir_full_path_from_prefix = o.get("Prefix")
        if return_full_paths:
            subdir = subdir_full_path_from_prefix
        else:
            subdir = subdir_full_path_from_prefix.replace(prefix, "")
            subdir = subdir.replace("/", "")
        subdirs.add(subdir)
    return list(subdirs)


def list_all_objects_in_s3_bucket_location(
    prefix: str = "",
    s3_resource: boto3.resource = None,
    return_full_paths: bool = False,
    bucket_name: str = "noaa-wcsd-pds",
) -> List[str]:
    """Lists all of the objects in a s3 bucket location denoted by `prefix`.
    Returns a list containing str. You get full paths if you specify the
    `return_full_paths` parameter.

    Args:
        prefix (str, optional): The bucket location. Defaults to "".
        s3_resource (boto3.resource, optional): The bucket resource object.
            Defaults to None.
        return_full_paths (bool, optional): Whether or not you want a full
            path from bucket root to the subdirectory returned. Set to false
            if you only want the subdirectory names listed. Defaults to False.
        bucket_name (str, optional): The bucket name. Defaults to
            "noaa-wcsd-pds".

    Returns:
        List[str]: A list of strings containing either the objects name or
            path, dependent on the `return_full_paths` parameter.
    """
    if not s3_resource:
        _, s3_resource, _ = create_s3_objs(bucket_name)

    object_keys = set()
    bucket = s3_resource.Bucket(bucket_name)
    for obj in bucket.objects.filter(Prefix=prefix):
        if return_full_paths:
            object_keys.add(obj.key)
        else:
            object_keys.add(obj.key.split("/")[-1])

    return list(object_keys)


def check_if_file_exists_in_gcp(
    bucket: storage.Bucket = None, file_path: str = ""
) -> bool:
    """Checks whether a particular file exists in GCP using the file path
    (blob).

    Args:
        bucket (storage.Bucket, optional): The bucket object used to check for
            the file. Defaults to None.
        file_path (str, optional): The blob file path within the bucket.
            Defaults to "".

    Returns:
        Bool: True if the file already exists, False otherwise.
    """

    return bucket.blob(file_path).exists()


def download_file_from_gcp(
    gcp_bucket: storage.Client.bucket,
    blob_file_path: str,
    local_file_path: str,
    debug: bool = False,
):
    """Downloads a file from the blob storage bucket.

    Args:
        gcp_bucket (storage.Client.bucket): The bucket object used for
            downloading from.
        blob_file_path (str): The blob's file path.
            Ex. "data/itds/logs/execute_rasp_ii/temp.csv"
            NOTE: This must include the file name as well as the extension.
        local_file_path (str): The local file path you wish to download the
            blob to.
        debug (bool): Whether or not to print debug statements.
    """

    blob = gcp_bucket.blob(blob_file_path, chunk_size=1024 * 1024 * 1)
    # Download from blob
    try:
        blob.download_to_filename(local_file_path)
        if debug:
            print(f"New data downloaded to {local_file_path}")
    except Exception:
        print(traceback.format_exc())
        raise


def download_file_from_gcp_as_string(
    gcp_bucket: storage.Client.bucket,
    blob_file_path: str,
):
    """Downloads a file from the blob storage bucket as a text string.

    Args:
        gcp_bucket (storage.Client.bucket): The bucket object used for
            downloading from.
        blob_file_path (str): The blob's file path.
            Ex. "data/itds/logs/execute_rasp_ii/temp.csv"
            NOTE: This must include the file name as well as the extension.
    """

    blob = gcp_bucket.blob(blob_file_path, chunk_size=1024 * 1024 * 1)
    # Download from blob
    try:
        return blob.download_as_text(encoding="utf-8")
    except Exception:
        print(traceback.format_exc())
        raise


def download_file_from_gcp_as_bytes(
    gcp_bucket: storage.Client.bucket, blob_file_path: str
) -> bytes:
    """Downloads a file from the blob storage bucket as a bytes object.

    Args:
        gcp_bucket (storage.Client.bucket): The bucket object used for
            downloading from.
        blob_file_path (str): The blob's file path.
            Ex. "data/itds/logs/execute_rasp_ii/temp.csv"
            NOTE: This must include the file name as well as the extension.

    Returns:
        bytes-like-object: The bytes representation of the file.
    """

    blob = gcp_bucket.blob(blob_file_path, chunk_size=1024 * 1024 * 1)
    # Download from blob
    try:
        return blob.download_as_bytes()
    except Exception:
        print(traceback.format_exc())
        raise


def download_folder_from_gcs(
    bucket_name: str = "",
    gcs_folder_prefix: str = "",
    local_destination_folder: str = ".",
):
    """Downloads a folder (blob-prefix) from GCS to a local directory.

    Args:
        bucket_name (str): The name of the GCS bucket.
        gcs_folder_prefix (str): The prefix of the folder in GCS to download.
            Ex. "NCEI/Reuben_Lasker/RL2107/EK80/data/netcdf/"
        local_destination_folder (str): The local directory to download the
            folder to.
                Ex. "./downloads/RL2107_netcdfs/"

    Returns:
        None
    """

    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)

    # Clean up the gcs folder prefix if it contains the bucket name.
    if bucket_name + "/" in gcs_folder_prefix:
        gcs_folder_prefix = gcs_folder_prefix.replace(bucket_name + "/", "")

    # List all blobs with the specified prefix
    blobs = bucket.list_blobs(prefix=gcs_folder_prefix)

    for blob in blobs:
        # Skip if the blob is just the folder placeholder (ends with '/')
        if blob.name.endswith("/"):
            continue

        # Create local path, maintaining the folder structure
        local_file_path = os.path.join(local_destination_folder, blob.name)

        # Ensure the local directory exists
        os.makedirs(os.path.dirname(local_file_path), exist_ok=True)

        # Download the file
        blob.download_to_filename(local_file_path)
        print(f"Downloaded: {blob.name} to {local_file_path}")


def delete_file_from_gcp(
    gcp_bucket: storage.Client.bucket, blob_file_path: str
):
    """Deletes a file from the storage bucket.

    Args:
        gcp_bucket (storage.Client.bucket): The bucket object used for
            downloading from.
        blob_file_path (str): The blob's file path.
            Ex. "data/itds/logs/execute_rasp_ii/temp.csv"
            NOTE: This must include the file name as well as the extension.
    Raises:
        AssertionError: If the file does not exist in GCP.
        Exception: If there is an error deleting the file.
    """

    file_exists_in_gcp = check_if_file_exists_in_gcp(
        gcp_bucket, blob_file_path
    )
    assert (
        file_exists_in_gcp
    ), f"File does not exist in GCP at `{blob_file_path}`."

    blob = gcp_bucket.blob(blob_file_path)
    try:
        blob.delete()
        return
    except Exception:
        print(traceback.format_exc())
        raise


def check_if_file_exists_in_s3(
    object_key: str = "",
    s3_resource: boto3.resource = None,
    s3_bucket_name: str = "",
) -> bool:
    """Checks to see if a file exists in an s3 bucket. Intended for use with
    NCEI, but will work with other s3 buckets as well.

    Args:
        object_key (str, optional): The object key (location of the object).
            Defaults to "".
        s3_resource (boto3.resource, optional): The boto3 resource for this
            particular bucket. Defaults to None.
        s3_bucket_name (str, optional): The bucket name. Defaults to "".

    Returns:
        bool: True if the file exists within the bucket. False otherwise.
    """

    try:
        s3_resource.Object(s3_bucket_name, object_key).load()
        return True
    except Exception:
        # object key does not exist.
        # print(e)
        return False


def check_if_folder_exists_in_s3(
    prefix: str = "",
    s3_resource: boto3.resource = None,
    bucket_name: str = "noaa-wcsd-pds",
) -> bool:
    """Checks to see if a folder exists in an s3 bucket by checking for the
    existence of any objects with the given prefix.

    Args:
        prefix (str, optional): The folder location. Defaults to "".
        s3_resource (boto3.resource, optional): The boto3 resource for this
            particular bucket. Defaults to None.
        bucket_name (str, optional): The bucket name. Defaults to "".

    Returns:
        bool: True if the folder exists within the bucket. False otherwise.
    """

    objects_with_prefix = list(
        s3_resource.Bucket(bucket_name)
        .objects.limit(count=1)
        .filter(Prefix=prefix)
    )
    return len(objects_with_prefix) > 0


def get_object_key_for_s3(
    file_url: str = "",
    file_name: str = "",
    ship_name: str = "",
    survey_name: str = "",
    echosounder: str = "",
):
    """Creates an object key for a file within s3 given the parameters above.

    Args:
        file_url (str, optional): The entire url to the file resource in s3.
            Starts with "https://" or "s3://". Defaults to "".
            NOTE: If this is specified, there is no need to provide the other
            parameters.
        file_name (str, optional): The file name (includes extension).
            Defaults to "".
        ship_name (str, optional): The ship name associated with this survey.
            Defaults to "".
        survey_name (str, optional): The survey name/identifier.
            Defaults to "".
        echosounder (str, optional): The echosounder used to gather the data.
            Defaults to "".
    """

    if file_url:
        # We replace the beginning of common file paths
        file_url = file_url.replace(
            "https://noaa-wcsd-pds.s3.amazonaws.com/", ""
        )
        file_url = file_url.replace("s3://noaa-wcsd-pds/", "")
        return file_url
    else:
        # We default to using the parameters to create an object key according
        # to NCEI standards.
        object_key = (
            f"data/raw/{ship_name}/{survey_name}/{echosounder}/{file_name}"
        )
        return object_key


def check_if_netcdf_file_exists_in_gcp(
    file_name: str = "",
    ship_name: str = "",
    survey_name: str = "",
    echosounder: str = "",
    data_source: str = "",
    gcp_storage_bucket_location: str = "",
    gcp_bucket: storage.Bucket = None,
    debug: bool = False,
) -> bool:
    """Checks if a netcdf file exists in GCP storage. If the bucket location is
    not specified, it will use the helpers to parse the correct location.

    Args:
        file_name (str, optional): The file name (includes extension).
            Defaults to "".
        ship_name (str, optional): The ship name associated with this survey.
            Defaults to "".
        survey_name (str, optional): The survey name/identifier.
            Defaults to "".
        echosounder (str, optional): The echosounder used to gather the data.
            Defaults to "".
        data_source (str, optional): The source of the file. Necessary due to
            the way the storage bucket is organized. Can be one of
            ["NCEI", "OMAO", "HDD"]. Defaults to "".
        gcp_storage_bucket_location (str, optional): The string representing
            the blob's location within the storage bucket. Defaults to "".
        gcp_bucket (storage.Bucket): The bucket object used for downloading.
        debug (bool, optional): Whether or not to print debug statements.
            Defaults to False.

    Returns:
        bool: True if the file exists in GCP, False otherwise.
    """

    if gcp_storage_bucket_location != "":
        gcp_storage_bucket_location = (
            helpers.parse_correct_gcp_storage_bucket_location(
                file_name=file_name,
                file_type="netcdf",
                survey_name=survey_name,
                ship_name=ship_name,
                echosounder=echosounder,
                data_source=data_source,
                debug=debug,
            )
        )
    netcdf_gcp_storage_bucket_location = (
        get_netcdf_gcp_location_from_raw_gcp_location(
            gcp_storage_bucket_location=gcp_storage_bucket_location
        )
    )
    # check if the file exists in gcp
    return check_if_file_exists_in_gcp(
        bucket=gcp_bucket, file_path=netcdf_gcp_storage_bucket_location
    )


# TODO: Implement correctly.
# def check_existence_of_supplemental_files(
#     file_name: str = "",
#     file_type: str = "raw",
#     ship_name: str = "",
#     survey_name: str = "",
#     echosounder: str = "",
#     debug: bool = False,
# ) -> RawFile:
#     """Checks the existence of supplemental files (idx, bot, etc.) for a raw
#     file. Will check for existence in all data sources.

#     Args:
#         file_name (str, optional): The file name (includes extension).
#             Defaults to "".
#         file_type (str, optional): The file type (do not include the dot ".")
#             Defaults to "".
#         ship_name (str, optional): The ship name associated with this survey.
#             Defaults to "".
#         survey_name (str, optional): The survey name/identifier. Defaults
#             to "".
#         echosounder (str, optional): The echosounder used to gather the data.
#             Defaults to "".
#         debug (bool, optional): Whether or not to print debug statements.
#             Defaults to False.

#     Returns:
#         RawFile: Returns a RawFile object, existence can be accessed as a
#             boolean via the variable within.
#             Ex. rf.idx_file_exists_in_ncei
#     """

#     # Create connection vars
#     gcp_stor_client, gcp_bucket_name, gcp_bucket = setup_gcp_storage_objs()
#     _, s3_resource, _ = create_s3_objs()

#     # Create the RawFile object.
#     rf = RawFile(
#         file_name=file_name,
#         file_type=file_type,
#         ship_name=ship_name,
#         survey_name=survey_name,
#         echosounder=echosounder,
#         debug=debug,
#         gcp_bucket=gcp_bucket,
#         gcp_bucket_name=gcp_bucket_name,
#         gcp_stor_client=gcp_stor_client,
#         s3_resource=s3_resource,
#     )

#     return rf


def bq_query_to_pandas(client: bigquery.Client = None, query: str = ""):
    """Takes a SQL query and returns the end result as a DataFrame."""

    job = client.query(query)
    return job.result().to_dataframe(create_bqstorage_client=False)


def list_all_objects_in_gcp_bucket_location(
    location: str = "",
    bucket_name: str = "",
    access_token: str = None,
) -> List[str]:
    """Gets all of the files within a GCP storage bucket location.

    Args:
        location (str, optional): The location to search for files. Defaults
            to "".
            Ex. "NCEI/Reuben_Lasker/RL2107"
        bucket_name (str, optional): The name of the GCP storage bucket to use.
            Defaults to the bucket name set by aalibrary.config.
        access_token (str, optional): The access token used to authenticate
            with GCP.
            Defaults to None, which will use the application default
            credentials (ADC) to authenticate.

    Returns:
        List[str]: A list of strings containing all URIs for each file in the
            bucket.
    """
    if bucket_name == "":
        bucket_name = get_current_gcp_bucket_name()
    if access_token:
        _, _, gcp_bucket = setup_gcp_storage_objs(
            gcp_bucket_name=bucket_name, access_token=access_token
        )
    else:
        storage_client = storage.Client()
        gcp_bucket = storage_client.bucket(bucket_name)

    all_blobs_in_this_location = []
    for blob in gcp_bucket.list_blobs(prefix=location):
        all_blobs_in_this_location.append(blob.name)
    return all_blobs_in_this_location


def list_all_folders_in_gcp_bucket_location(
    location: str = "",
    gcp_bucket: storage.Client.bucket = None,
    return_full_paths: bool = True,
) -> List[str]:
    """Lists all of the folders in a GCP storage bucket location.

    Args:
        location (str, optional): The blob location you would like to get the
            folders of. Defaults to "".
        gcp_bucket (storage.Client.bucket, optional): The gcp bucket to use.
            Defaults to None.
        return_full_paths (bool, optional): Whether or not to return full
            paths. Defaults to True.

    Returns:
        List[str]: A list of strings containing the folder names or full paths.
    """

    if location and not location.endswith("/"):
        location += "/"

    blobs_iterator = gcp_bucket.list_blobs(prefix=location, delimiter="/")

    folder_prefixes = []
    # We MUST iterate through all blobs, since this is a lazy-loading iterator.
    for _ in blobs_iterator:
        ...

    if blobs_iterator.prefixes:
        for p in blobs_iterator.prefixes:
            folder_prefixes.append(p)

    if return_full_paths:
        return folder_prefixes
    else:
        return [b.split("/")[-2] for b in folder_prefixes]


def check_if_folder_exists_in_gcp(
    gcp_bucket: storage.Client.bucket = None,
    folder_prefix: str = "",
) -> bool:
    """Checks if a folder exists in a GCP bucket by checking for the existence
    of any objects with the given folder prefix. Works on empty folders as
    well.

    Args:
        gcp_bucket (storage.Client.bucket, optional): The GCP bucket client
            object. If none, one will be created for you based on the default
            project and bucket within the environment variables.
            Defaults to None.
        folder_prefix (str, optional): The folder prefix to check for
            existence.
            Defaults to "".
            Example: "NCEI/Reuben_Lasker/RL2107/EK80/data/netcdf"

    Returns:
        bool: True if the folder exists, False otherwise.
    """

    if gcp_bucket is None:
        _, _, gcp_bucket = setup_gcp_storage_objs()

    if folder_prefix and not folder_prefix.endswith("/"):
        folder_prefix += "/"

    folder_name = folder_prefix.split("/")[-2]
    parent_dir = "/".join(folder_prefix.split("/")[:-2]) + "/"

    folders_in_parent_dir = list_all_folders_in_gcp_bucket_location(
        location=parent_dir,
        gcp_bucket=gcp_bucket,
        return_full_paths=False,
    )

    return folder_name in folders_in_parent_dir


def get_data_lake_directory_client(
    config_file_path: str = "",
) -> DataLakeServiceClient:
    """Creates a data lake directory client. Returns an object of type
    DataLakeServiceClient.

    Args:
        config_file_path (str, optional): The location of the config file.
            Needs a `[DEFAULT]` section with a `azure_connection_string`
            variable defined. Defaults to "".

    Returns:
        DataLakeServiceClient: An object of type DataLakeServiceClient, with
            connection to the connection string described in the config.
    """

    config = configparser.ConfigParser()
    config.read(config_file_path)

    azure_service = DataLakeServiceClient.from_connection_string(
        conn_str=config["DEFAULT"]["azure_connection_string"]
    )

    return azure_service


def get_service_client_sas(
    account_name: str, sas_token: str
) -> DataLakeServiceClient:
    """Gets an azure service client using an SAS (shared access signature)
    token. The token must be created in Azure.

    Args:
        account_name (str): The name of the account you are trying to create a
            service client with. This is usually a storage account that is
            attached to the container.
        sas_token (str): The complete SAS token.

    Returns:
        DataLakeServiceClient: An object of type DataLakeServiceClient, with
            connection to the container/file the SAS allows access to.
    """
    account_url = f"https://{account_name}.dfs.core.windows.net"

    # The SAS token string can be passed in as credential param or appended to
    # the account URL
    service_client = DataLakeServiceClient(account_url, credential=sas_token)

    return service_client


if __name__ == "__main__":
    from aalibrary import config

    config.use_gcp_dev()
    s3_client, s3_resource, s3_bucket = create_s3_objs()
    gcp_stor_client, gcp_bucket_name, gcp_bucket = setup_gcp_storage_objs()
    # all_objs = list_all_objects_in_s3_bucket_location(
    #     prefix="data/raw/Reuben_Lasker/RL2107/metadata",
    #     s3_resource=s3_bucket
    # )

    # print(all_objs)
    # print(
    #     list_all_objects_in_gcp_bucket_location(
    #         location="NCEI/Reuben_Lasker/RL2107",
    #         gcp_bucket=gcp_bucket,
    #     )
    # )

    # print(
    #     list_all_folders_in_gcp_bucket_location(
    #         "NCEI/Reuben_Lasker/RL2107/EK80/data/",
    #         gcp_bucket,
    #         return_full_paths=False,
    #     )
    # )
    # print(
    #     check_if_file_exists_in_gcp(
    #         bucket=gcp_bucket,
    #         file_path="ggn-nmfs-aa-dev-1-data/NCEI/Reuben_Lasker/RL2107/EK80/data/netcdf/",
    #     )
    # )
    # print(
    #     check_if_folder_exists_in_s3(
    #         prefix="data/raw/Reuben_Lasker/", s3_resource=s3_resource
    #     )
    # )
    # print(
    #     get_schema_from_bigquery_table(
    #         bq_client=None, table_name="aalibrary_file_metadata"
    #     )
    # )

    # print(
    #     len(
    #         list_all_objects_in_gcp_bucket_location(
    #             location="HDD/Henry_B_Bigelow/HB2407/",
    #         )
    #     )
    # )

    run_az_command(["login"])
