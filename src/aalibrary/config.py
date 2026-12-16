"""Used for storing environment-specific settings such as database URIs and
such.
Also contains functions for setting environment variables to use different GCP
resources."""

import sys
import os

from loguru import logger

logger.remove()  # remove default handler so you're explicit
logger.add(sys.stderr, level="INFO")

GCP_DEV_PROJECT_ID = "ggn-nmfs-aa-dev-1"
GCP_PROD_PROJECT_ID = "ggn-nmfs-aa-prod-1"
GCP_DEV_BUCKET_NAME = "ggn-nmfs-aa-dev-1-data"
GCP_PROD_BUCKET_NAME = "ggn-nmfs-aa-prod-1-data"
NCEI_BUCKET_NAME = "noaa-wcsd-pds"
OCEAN_DATA_LAKE_STORAGE_ACCOUNT_NAME = "stodlnoaaomaoprod"
OCEAN_DATA_LAKE_STORAGE_ACCOUNT_URL = (
    f"https://{OCEAN_DATA_LAKE_STORAGE_ACCOUNT_NAME}.blob.core.windows.net"
)

RAW_DATA_FILE_TYPES = ["raw", "idx", "bot", "evi"]
CONVERTED_DATA_FILE_TYPES = ["netcdf", "nc"]
METADATA_FILE_TYPES = ["json"]
AUXILIARY_EV_FILE_TYPES = ["EV", "evb"]
AUXILIARY_REGION_DEFS_FILE_ENDINGS = ["rdefs.evr", "regiondefs.csv"]
AUXILIARY_SEABED_LINES_FILE_ENDINGS = [".evl"]
AUXILIARY_TEMPLATE_FILE_FILE_ENDINGS = ["template.ev"]
AUXILIARY_SA_FILE_FILE_ENDINGS = [
    "sa_Cells.csv",
    "sa_RegionsByCells.csv",
    "Cells_sa.csv",
    "_sa.csv",
]
CALIBRATION_MANUFACTURER_REPORT_FILE_BEGINNINGS = ["CalibrationDataFile"]
CALIBRATION_STANDARDIZED_REPORT_FILE_ENDINGS = ["config-1.yaml"]
VALID_FILETYPES = ["raw", "idx", "netcdf", "nc", "json", "bot", "evi"]
VALID_FILE_ENDINGS = (
    RAW_DATA_FILE_TYPES
    + CONVERTED_DATA_FILE_TYPES
    + METADATA_FILE_TYPES
    + AUXILIARY_EV_FILE_TYPES
    + AUXILIARY_REGION_DEFS_FILE_ENDINGS
    + AUXILIARY_SEABED_LINES_FILE_ENDINGS
    + AUXILIARY_TEMPLATE_FILE_FILE_ENDINGS
    + AUXILIARY_SA_FILE_FILE_ENDINGS
)

VALID_ECHOSOUNDERS = [
    "ar040-hat-55145",
    "ar040-jax-5146",
    "ar040-vac-55144",
    "ar049-hat-5145",
    "ar049-vac-5144",
    "DAFT1-C11-201701",
    "DAFT2-C1-201701",
    "DAFT4-C11-201801",
    "DAFT5-C1-201801",
    "DAFT6-C4-201801",
    "EK500",
    "EK60-EK5",
    "EK60",
    "EK80",
    "EM122",
    "EM124",
    "EM2040",
    "EM2040C",
    "EM2040P",
    "EM2045",
    "EM3002",
    "EM302",
    "EM304",
    "EM710",
    "EM712",
    "en615-hat-55145",
    "en615-jax-55146",
    "en615-vac-55144",
    "en626-hat-55145",
    "en626-jax-55146",
    "en626-vac-55144",
    "ES60",
    "ES80",
    "GU1402L1",
    "GU1402L2",
    "M3",
    "ME70",
    "MS70",
    "RESON7125",
    "sme100-201901",
    "sme120-201901",
    "sme140-201901",
    "sme80-201901",
]
VALID_DATA_SOURCES = ["NCEI", "OMAO", "HDD", "TEST"]


def use_gcp_dev() -> None:
    """Sets environment variables to use GCP development resources."""
    os.environ["AALIBRARY_GCP_PROJECT_ID"] = GCP_DEV_PROJECT_ID
    os.environ["AALIBRARY_GCP_BUCKET_NAME"] = GCP_DEV_BUCKET_NAME
    logger.debug("You are now using the GCP Dev environment.")


def use_gcp_prod() -> None:
    """Sets environment variables to use GCP production resources."""
    os.environ["AALIBRARY_GCP_PROJECT_ID"] = GCP_PROD_PROJECT_ID
    os.environ["AALIBRARY_GCP_BUCKET_NAME"] = GCP_PROD_BUCKET_NAME
    logger.debug("You are now using the GCP Prod environment.")


def use_gcp_default() -> None:
    """Production, unless the environment already names a project.

    What `import aalibrary` does. A project already in
    ``AALIBRARY_GCP_PROJECT_ID`` is kept; its bucket is
    ``AALIBRARY_GCP_BUCKET_NAME`` when set, else the AA-SI convention
    ``<project>-data`` (the production and development buckets follow it).
    """
    project_id = os.getenv("AALIBRARY_GCP_PROJECT_ID", "").strip()
    if not project_id:
        use_gcp_prod()
        return
    bucket_name = os.getenv("AALIBRARY_GCP_BUCKET_NAME", "").strip()
    os.environ["AALIBRARY_GCP_BUCKET_NAME"] = bucket_name or f"{project_id}-data"
    logger.debug(f"Using the GCP project '{project_id}' from the environment.")


def use_custom_gcp_environment(project_id: str, bucket_name: str) -> None:
    """Sets environment variables to use the custom GCP resources. specified by
    the user.

    Args:
        project_id (str): The GCP project ID to use.
        bucket_name (str): The GCP bucket name to use.
    """
    os.environ["AALIBRARY_GCP_PROJECT_ID"] = project_id
    os.environ["AALIBRARY_GCP_BUCKET_NAME"] = bucket_name
    logger.debug(
        "You are now using a custom GCP environment with project ID"
        f" '{project_id}' and bucket name '{bucket_name}'."
    )


def get_current_gcp_project_id() -> str:
    """Returns the current GCP project ID being used."""
    return os.getenv("AALIBRARY_GCP_PROJECT_ID")


def get_current_gcp_bucket_name() -> str:
    """Returns the current GCP bucket name being used."""
    return os.getenv("AALIBRARY_GCP_BUCKET_NAME")


def set_current_odl_credentials(credentials: str) -> None:
    """Sets the current ODL credentials to use.

    Args:
        credentials (str): The ODL credentials to set.
    """
    os.environ["AALIBRARY_ODL_CREDENTIALS"] = credentials
    logger.debug("You are now using the specified ODL credentials.")


def get_current_odl_credentials() -> str:
    """Returns the current ODL credentials being used.
    NOTE: If none are set, please use
    `cloud_utils.sign_in_to_odl_with_interactive_browser_broker()` to set them.
    """
    return os.getenv("AALIBRARY_ODL_CREDENTIALS")
