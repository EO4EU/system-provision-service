import json
import logging
import requests
from boto3 import client
from src.config import base
from src.datastore.direct_cluster_access import get_k8s_api_client
from src.kube_ctl.kube_tasks import (get_workflow_config_map, delete_deployment, delete_service,
                                     remove_pvc_storage, wait_for_namespace_deletion)

from src.kube_ctl.communications import ProvisionCommunications


def cleanup_transient_resources(workflow_name, send_wfe_ack: bool = True):
    comms = ProvisionCommunications()
    workflow_config = get_workflow_config_map(workflow_name)

    logging.info(f"Deleting namespace for \"{workflow_name}\"...")
    try:
        get_k8s_api_client().delete_namespace(workflow_name)
        wait_for_namespace_deletion(workflow_name)
    except Exception as e:
        logging.warning(f"Failed to delete namesapce for \"{workflow_name}\": {e}")

    if workflow_config is None:
        logging.warning(f"Failed to read configmap for \"{workflow_name}\"")
    else:
        # FIXME: See if we can do this without the workflow data
        comms.set_workflow_data(workflow_config)

        logging.info(f"Stopping fusion for \"{workflow_name}\"...")
        try:
            comms.manage_fusion_engine(base.STOPPING_STATE)
        except Exception as e:
            logging.warning(f"Failed to stop fusion for \"{workflow_name}\": {e}")

        logging.info(f"Stopping ML for \"{workflow_name}\"...")
        try:
            comms.manage_ml(base.STOPPING_STATE)
        except Exception as e:
            logging.warning(f"Failed to stop ML for \"{workflow_name}\": {e}")

        # NOTE: This is duplicate work and only here because old workflows
        # had different topic names in the past: We need it for backwards compatibility
        logging.info(f"Deleting legacy topics for \"{workflow_name}\"...")
        try:
            comms.remove_workflow_topics()
        except Exception as e:
            logging.warning(f"Failed to delete legacy topics for \"{workflow_name}\": {e}")

    logging.info(f"Updating registry for \"{workflow_name}\"")
    try:
        comms.update_registry(base.STOPPING_STATE)
    except Exception as e:
        logging.warning(f"Failed to update registry for \"{workflow_name}\": {e}")

    logging.info(f"Deleting topics for \"{workflow_name}\"...")
    try:
        comms.cleanup_workflow_topics(workflow_name)
    except Exception as e:
        logging.warning(f"Failed to delete topics for \"{workflow_name}\": {e}")

    logging.info(f"Sending deletion notification for \"{workflow_name}\"")
    try:
        comms.delete_notification()
    except Exception as e:
        logging.warning(f"Failed to send deletion notification for \"{workflow_name}\": {e}")

    if send_wfe_ack:
        logging.info(f"Sending delete WFE ack for \"{workflow_name}\"")
        try:
            comms.wfe_delete_ack(workflow_name)
        except Exception as e:
            logging.warning(f"Failed to send delete WFE ack for \"{workflow_name}\": {e}")


def delete_eo4eu_workflow(workflow_name, communications, send_wfe_ack: bool = True):
    cleanup_transient_resources(workflow_name)


def delete_resources(clean_up_data):
    try:
        parsed_data = json.loads(clean_up_data)
        workflow_name = parsed_data.get("workflow_id")
        # We don't send a WFE ack here, because doing so will change the UI to "stopped"
        cleanup_transient_resources(workflow_name, send_wfe_ack = False)
    except Exception as e:
        logging.error(f"Failed to delete resources: {e}")
    # import logging
    # logging.info(f"Deleting resources for workflow {workflow_name}")
    # eo4eu_messenger = ProvisionCommunications()
    # rmd_workflow_config = get_workflow_config_map(workflow_name)
    # if rmd_workflow_config.get("FAAS"):
    #     faas_deployment_name = rmd_workflow_config["FAAS"].replace(".", "-")
    #     faas_service_name = f"svc-{faas_deployment_name}"
    #     delete_deployment(faas_deployment_name, "openfaas-fn")
    #     delete_service(faas_service_name, "openfaas-fn")
    # remove_pvc_storage(workflow_name)
    # eo4eu_messenger.set_workflow_data(rmd_workflow_config)
    # eo4eu_messenger.remove_workflow_topics()
    # eo4eu_messenger.manage_fusion_engine(base.STOPPING_STATE)
    # eo4eu_messenger.manage_ml(base.STOPPING_STATE)
    # # eo4eu_messenger.manage_ar_xr(base.STOPPING_STATE)
    # get_k8s_api_client().delete_namespace(workflow_name)
    # wait_for_namespace_deletion(workflow_name)
    # # this is for the AR XR
    # eo4eu_messenger.update_registry(base.STOPPING_STATE)

# Deletes all indices associated with the workflow
# Returns empty string if successful
def delete_workflow_indices(
    workflow_id: str,
    auth_retries: int = 5,
    delete_retries: int = 5
):
    client_id = base.OPENSEARCH_CLIENT_ID
    client_secret = base.OPENSEARCH_CLIENT_SECRET
    auth_url = base.OPENSEARCH_AUTH_URL
    opensearch_url = base.OPENSEARCH_URL

    logging.info(f"Deleting opensearch indices for workflow {workflow_id}")
    logging.info(f"Getting auth token from {auth_url}")
    jwt, last_response = None, None
    for _ in range(auth_retries):
        try:
            response = requests.post(
                auth_url,
                data = {
                    "grant_type":    "client_credentials",
                    "scope":         "openid profile email groups roles",
                    "client_id":     client_id,
                    "client_secret": client_secret,
                }
            )
            if response.status_code == 200:
                jwt = response.json()["access_token"]
                break
            else:
                last_response = f"HTTP {response.status_code} - {response.text}"
        except Exception as e:
            last_response = str(e)

    if jwt is None:
        logging.warning(f"Failed to get opensearch auth token: {last_response}")
        return

    logging.info(f"Sending DELETE {opensearch_url}/workflow-{workflow_id}-*")
    last_response = None
    for _ in range(delete_retries):
        try:
            response = requests.delete(
                f"{opensearch_url}/workflow-{workflow_id}-*",
                headers = {"Authorization": f"Bearer {jwt}"},
                verify = False
            )
            if response.status_code == 200 and response.json()["acknowledged"]:
                return
            else:
                last_response = f"HTTP {response.status_code} - {response.text}"
        except Exception as e:
            last_response = str(e)

    logging.warning(f"Failed to delete opensearch indices: {last_response}")
