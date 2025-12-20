import base64
import logging
import os

from src.config import base
from src.datastore.direct_cluster_access import getLocalSecret


def initialize_base():
    data = getLocalSecret("provision-access", "provision-handler")

    decoded_data = {}

    for key, value in data.items():
        decoded_data[key] = base64.b64decode(value).decode("utf-8")

    base.EO4EU_ENVIRONMENT = decoded_data.get("eo4eu_environment")
    base.ELASTIC_NAME = decoded_data.get("post_pro_client_id")
    base.ELASTIC_PASS = decoded_data.get("post_pro_client_secret")
    base.S3_ENDPOINT_URL = decoded_data.get("S3_ENDPOINT_URL")
    base.RESOURCE_TYPE = decoded_data.get("RESOURCE_TYPE")
    base.REGION_NAME = decoded_data.get("REGION_NAME")
    base.AWS_ACCESS_ID_B64 = decoded_data.get("AWS_ACCESS_ID_B64")
    base.AWS_ACCESS_KEY_B64 = decoded_data.get("AWS_ACCESS_KEY_B64")
    base.AWS_ACCESS_ID = decoded_data.get("AWS_ACCESS_ID")
    base.AWS_ACCESS_KEY = decoded_data.get("AWS_ACCESS_KEY")
    base.ADAM_KEY = decoded_data.get("ADAM_KEY")
    base.ADAM_URL = decoded_data.get("ADAM_URL")
    base.ADS_KEY = decoded_data.get("ADS_KEY")
    base.ADS_URL = decoded_data.get("ADS_URL")
    base.CDS_KEY = decoded_data.get("CDS_KEY")
    base.CDS_URL = decoded_data.get("CDS_URL")
    base.DDS_KEY = decoded_data.get("DDS_KEY")
    base.DDS_URL = decoded_data.get("DDS_URL")
    base.DE_USER_EMAIL = decoded_data.get("de_user_email")
    base.DE_API_KEY = decoded_data.get("de_api_key")
    base.ELASTIC_HOST = decoded_data.get("ELASTIC_HOST")
    base.REGISTRY_DOMAIN = decoded_data.get("domain")
    base.USERNAME = decoded_data.get("username")
    base.TOKEN = decoded_data.get("token")
    base.OLD_REGISTRY_DOMAIN = decoded_data.get("old_domain")
    base.OLD_USERNAME = decoded_data.get("old_username")
    base.OLD_TOKEN = decoded_data.get("old_token")
    base.SENTINELHUB_CLIENT_ID = decoded_data.get("sentinelhub_client_id")
    base.SENTINELHUB_CLIENT_SECRET = decoded_data.get("sentinelhub_client_secret")
    base.EUMETSAT_SFTP_PASS = decoded_data.get("eumetsat_sftp_pass")
    base.EUMETSTAT_SFTP_USER = decoded_data.get("eumetsat_sftp_user")
    base.EUMETSTAT_SFTP_USER_DAILY = decoded_data.get("eumetsat_sftp_user_daily")
    base.EUMETSAT_SFTP_PASS_DAILY = decoded_data.get("eumetsat_sftp_pass_daily")
    base.CLOUDFLARE_ID = decoded_data.get("cloudflare_id")
    base.CLOUDFLARE_SECRET = decoded_data.get("cloudflare_secret")
    base.CLUSTER_PROJECT_ID = {"field.cattle.io/projectId": "c-m-qhwzqr6k:p-6b875"}
    base.OPENSEARCH_CLIENT_ID = decoded_data.get("opensearch_client_id")
    base.OPENSEARCH_CLIENT_SECRET = decoded_data.get("opensearch_client_secret")
    base.OPENSEARCH_URL = decoded_data.get("opensearch_url")
    base.OPENSEARCH_AUTH_URL = decoded_data.get("opensearch_auth_url")
    debug_value = os.environ.get('DEBUG')

    if debug_value is not None and debug_value.lower() == 'true':
        logging.info("====================   DEBUG mode is enabled   ====================")
        base.FAAS_URL_INTERNAL = "https://faasgw.apps.dev.eo4eu.eu/function/"
        base.CLUSTER_PROJECT_ID = {"field.cattle.io/projectId": "c-m-fk4vpxl5:p-fptkp"}
        base.PRE_PRO_IMAGE = "registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/pre-pro:dev"
        base.POST_PRO_IMAGE = "registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/post-pro:dev"
        base.FAAS_END_POINT = base.FAAS_DEV_END_POINT
        base.FAAS_PYTHON_PROXY = "registry.apps.eo4eu.eu/eo4eu/eo4eu-openfaas-operations/faas-proxy/python:dev"
        base.FAAS_JUPYTER_PROXY = "registry.apps.eo4eu.eu/eo4eu/eo4eu-openfaas-operations/faas-proxy/jupyter:dev"



def print_specific_env_variable(variable_name):
    value = os.getenv(variable_name)
    if value is not None:
        logging.info(f"{variable_name}: {value}")
    else:
        logging.info(f"The environment variable {variable_name} is not set.")
