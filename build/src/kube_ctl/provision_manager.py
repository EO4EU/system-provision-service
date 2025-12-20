import asyncio
#provision_manager.py
import json
import logging
import time
import os
import traceback

from src.config import base
from src.kube_ctl.communications import ProvisionCommunications
from src.kube_ctl.component_manager import ComponentManager
from src.kube_ctl.kube_tasks import list_deployments, watch_deployment, namespace_exists
from src.kube_ctl.kubectl_handler import KubeCallsApi
from src.kube_ctl.resource_manager import resource_manager
from src.kube_ctl.utilities import str_is_base64, check_message_format
from src.kube_ctl.workflow_manager import delete_eo4eu_workflow, delete_workflow_indices
from src.monitoring.Notifier import Notifier
from src.prometheus_utils.provision_metrics import ProvisionSvcProm
from src.kube_ctl.exceptions import ProvisionError

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
logging.basicConfig()


class ProvisionService:
    def __init__(self):
        ProvisionSvcProm.start_http_server()
        self.faas_functions = {}

    def __call__(self, dsl_input: str):
        try:
            if dsl_input is None or len(dsl_input) < 50:
                logging.warning(f"Received Input not usable or valid.")
                return

            ProvisionSvcProm.incoming_messages_counter()

            kubeapi = KubeCallsApi()
            comms = ProvisionCommunications()

            # determining the input is a workflow message or a delete action
            if check_message_format(dsl_input):
                logging.info("Input message seems like stop or delete action")
                self.stop_or_delete(dsl_input, comms)
                return

            logging.info("Checking if input message is a create action")
            workflow_id = None
            try:
                logging.info("Loading Data from DSL input")
                workflow_id = kubeapi.load_data(dsl_input)
                logging.info(f"Loaded Data from DSL input")
            except Exception as e:
                logging.warning(f"Input message is not a valid create action: {e}")
                return

            try:
                logging.info("Beginning create action")
                self.create(workflow_id, kubeapi, comms)
                logging.info(f"Finished create action")
            except ProvisionError as prov_exc:
                self.create_error(workflow_id, str(prov_exc), comms)
            except Exception as exc:
                logging.error(f"Internal error: {exc}")
                self.create_error(workflow_id, "Internal error", comms)
        except Exception as e:
            logging.critical(f"Unexpected error: {e}")

    def create_error(self, workflow_id: str, error_blurb: str, comms: ProvisionCommunications):
        logging.critical(f"Error in create action: {error_blurb}")
        Notifier.critical(error_blurb, workflow_id)
        comms.set_workflow_created(False)
        comms.wfe_ack(error_blurb)
        os.environ["STATUS"] = "FAILED"
        ProvisionSvcProm.provision_errors()

    def create(self, workflow_id: str, kubeapi: KubeCallsApi, comms: ProvisionCommunications):
        comms.set_workflow_name(workflow_id)

        logging.info(f"Preparing Workflow ConfigMap")
        configmap_data, input_error = kubeapi.prepareWorkflowConfigMap()
        logging.info(f"Prepared Workflow ConfigMap")
        comms.set_workflow_data(configmap_data)

        logging.info("Sending schema to Notification Manager")
        comms.workflow_notification(kubeapi.get_notification_data())
        logging.info("Sent schema to Notification Manager")

        if input_error is not None:
            raise ProvisionError(input_error)

        # FIXME: These global variables need to be removed ASAP, but they
        # exist all over the codebase
        base.WORKFLOW_ID = configmap_data["namespace"]
        base.S3_BUCKET_NAME = configmap_data["namespace"]

        eo4eu_resources = resource_manager(kubeapi)
        logging.info(f"Creating Namespace: {base.WORKFLOW_ID}")
        namespace_created = kubeapi.create_namespace()
        logging.info(f"Namespace Created: {namespace_created}")

        if not namespace_created:
            # NOTE: We don't use ProvisionError here because it's not
            # understandable by the user
            raise ValueError("namespace could not be created")

        # FIXME!!!: All these functions should throw exceptions on failure
        logging.info(f"Creating S3 Secret")
        eo4eu_resources.create_s3_secret()
        logging.info(f"Created S3 Secret")

        logging.info(f"Creating Eumetsat Secret")
        eo4eu_resources.create_eumetsat_secret()
        logging.info(f"Created Eumetsat Secret")

        logging.info(f"Creating ELS Secret")
        eo4eu_resources.create_els_secret()
        logging.info(f"Created ELS Secret")

        logging.info(f"Creating Image Pull Secret")
        image_pull_secret = eo4eu_resources.create_image_pull_secret()
        logging.info(f"Created Image Pull Secret")

        logging.info(f"Creating EO4EU Main ConfigMaps")
        eo4eu_resources.create_configmaps()
        logging.info(f"Created EO4EU Main ConfigMaps")

        eo4eu_components = ComponentManager(kubeapi, configmap_data, image_pull_secret)

        logging.info(f"Creating Pre Processor")
        eo4eu_components.create_pre_pro_job()
        logging.info(f"Created Pre Processor")

        logging.info(f"Creating Post Processor")
        eo4eu_components.create_post_pro_job()
        logging.info(f"Created Post Processor")

        if "FAAS_occurrences" in configmap_data and configmap_data["FAAS_occurrences"] is not None:
            eo4eu_resources.create_faas_cloudflare_secret()
            logging.info(f"Creating FaaS components")
            deployed_instances = eo4eu_components.create_faas_funcs_jobs(int(configmap_data["FAAS_occurrences"]))
            if deployed_instances >= 0:
                logging.info(f"Created {deployed_instances} FaaS components")

        logging.info(f"Verifying Namespace Creation")
        if not namespace_exists(base.WORKFLOW_ID, True):
            raise ValueError("Namespace does not exist")

        logging.info(f"Namespace was created")
        comms.set_workflow_created(True)

        logging.info(f"Creating Workflow Topics")
        comms.create_workflow_topics()
        logging.info(f"Created Workflow Topics")

        logging.info(f"Creating S3 Bucket")
        comms.create_s3_bucket()
        logging.info(f"Created S3 Bucket")

        # Making sure the pre processor is running before sending it a message
        pre_pro_time = asyncio.run(watch_deployment(
            workflow_id, "pre-processor",
            write_to_s3 = False,
            backoff_time = 20,
            tries = 10,
        ))
        if pre_pro_time < 0:
            raise ValueError("Timed out waiting for the pre processor to initialize")

        logging.info(f"Measured time for pre processor: {pre_pro_time}s")
        comms.wfe_ack()
        comms.start_pre_pro()

        status = comms.manage_fusion_engine()
        if status is None:
            logging.info(f"No fusion engine")

        status = comms.manage_ml()
        if status is None:
            logging.info(f"No ML")

        status = comms.initiate_cfs()
        if status is None:
            logging.info(f"No CFS")

        status = comms.manage_ar_xr()
        if status is None:
            logging.info(f"No AR_XR")

        comms.update_registry(base.RUNNING_STATE)

        os.environ["STATUS"] = base.WORKFLOW_ID

    def stop_or_delete(self, dsl_input: str, comms: ProvisionCommunications):
        # Converting the kafka message to json to detect the action
        # Note: This function only gets called after a successful call to
        # check_message_format, so we can assume dsl_input is a valid JSON message
        dsl_json = json.loads(dsl_input)
        logging.info(f"DSL JSON: {dsl_json}")
        workflow_name = dsl_json["workflow_name"]
        operation = dsl_json["operation"]

        if operation not in ["stop", "delete"]:
            logging.info("Operation is neither STOP nor DELETE, skipping")
            return
        else:
            logging.info(f"Received {operation.upper()} operation for workflow {workflow_name}")

        try:
            # Changing the s3 bucket name for all the code
            # Note: this is needed for ProvisionCommunications.delete_s3_bucket
            base.S3_BUCKET_NAME = workflow_name
            comms.set_workflow_name(workflow_name)
            workflow_exists = namespace_exists(workflow_name)

            # Deleting transient resources (k8s resources, kafka topics, etc)
            # For both STOP and DELETE, we want to clean this stuff up
            # NOTE: "delete_eo4eu_workflow" is actually for stopping, NOT deleting!
            if workflow_exists:
                logging.info(f"Stopping workflow {workflow_name}")
                # We don't send a WFE ACK here because it is done in the finally clause
                delete_eo4eu_workflow(workflow_name, comms, send_wfe_ack = False)
                logging.info(f"Stopped workflow {workflow_name}")
            else:
                logging.info(f"Workflow {workflow_name} is already stopped.")

            # Delete persistent resources (S3 bucket, OpenSearch indices, AR_XR files)
            if operation == "delete":
                comms.delete_s3_bucket()
                delete_workflow_indices(workflow_name)
                comms.manage_ar_xr(base.STOPPING_STATE)
        except Exception as e:
            logging.critical(f"Unexpected error in {operation.upper()} operation: {e}")
        finally:
            # Making sure the WFE always gets a delete ACK if the operation
            # is STOP or DELETE, even if it has failed! We ALWAYS want the UI
            # to be updated when the user hits the button
            comms.wfe_delete_ack(workflow_name)
