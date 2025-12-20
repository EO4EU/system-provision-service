# Description: This file contains the class KubeCallsApi
#kubecal_handler.py
# which is responsible for handling the kubectl commands
import base64
import time
import yaml
import logging
from kubernetes import client
from src.datastore.direct_cluster_access import get_k8s_api_client
from src.monitoring.Notifier import Notifier
from src.prometheus_utils.provision_metrics import ProvisionSvcProm
from src.config import base
from src.kube_ctl.exceptions import ProvisionError


class KubeCallsApi:
    namespace = ""
    deployments = {}
    relation = {}
    yaml_message = {}
    decoded_msg = ""
    config_map_data_dict = []
    preprocessor_code = ""
    metadata = ""

    def __init__(self):
        self.configMapData = {}

    def load_data(self, base64_msg):
        message_bytes = base64.b64decode(base64_msg)
        decoded_msg = message_bytes.decode("utf-8")
        yaml_message = yaml.safe_load(decoded_msg)
        namespace = yaml_message.get("namespace")
        for item in yaml_message["deployment"]:
            if "source" in item:
                source_base64 = item["source"]
                self.preprocessor_code = source_base64
                self.metadata = item["metaInfo"]
                break
        self.yaml_message = yaml_message
        self.namespace = namespace
        return self.namespace

    def create_namespace(self):
        existing_namespaces = [ns.metadata.name for ns in get_k8s_api_client().list_namespace().items]
        if self.namespace in existing_namespaces:
            return False

        namespace_description = client.V1Namespace(
            api_version="v1",
            kind="Namespace",
            metadata=client.V1ObjectMeta(
                name=self.namespace,
                annotations=base.CLUSTER_PROJECT_ID,
            ),
        )
        try:
            get_k8s_api_client().create_namespace(namespace_description)
            ProvisionSvcProm.provision_successful_op()
            # Notifier.success(f"Namespace creation success!", self.namespace)
        except client.ApiException as e:
            logging.fatal(f"Namespace creation failed with status='{e.status}'")
            ProvisionSvcProm.provision_errors()
            # Notifier.critical(f"Namespace creation failed with status='{e.status}'", self.namespace)
        return True

    def _get_first_component_node_id(self) -> str:
        all_from_components = set(
            relation["from"]
            for relation in self.yaml_message["relation"]
        )
        all_to_components = set(
            relation["to"]
            for relation in self.yaml_message["relation"]
        )

        # The first component will be the one which has no "to" relation
        # pointed towards it. If there are more or less than one, we consider
        # that an error
        starts = all_from_components.difference(all_to_components)
        if len(starts) != 1:
            raise ValueError(
                f"Expected one component as the beginning of the workflow, found {len(starts)}: {starts}"
            )

        (first_component,) = starts
        return first_component

    def _get_next_component_node_ids(self, node_id: str) -> list[str]:
        return [
            relation["to"]
            for relation in self.yaml_message["relation"]
            if relation["from"] == node_id
        ]

    def _get_ordered_components(self) -> list[dict]:
        try:
            components_by_node_id = {
                component["name"]: component
                for component in self.yaml_message["deployment"]
            }

            node_id = self._get_first_component_node_id()
            ordered_components = [components_by_node_id[node_id]]
            for _ in range(1000):  # Paranoia: Making sure this ends someday
                node_ids = self._get_next_component_node_ids(node_id)
                if len(node_ids) == 0:
                    return ordered_components

                for nid in node_ids:
                    ordered_components.append(components_by_node_id[nid])

                node_id = node_ids[-1]

            raise ValueError("Component relation graph seems cyclic")
        except Exception as e:
            logging.warning(f"Failed to get ordering of components, will assume they are already ordered: {e}")

        return self.yaml_message["deployment"]

    def get_notification_data(self) -> dict:
        faas_components, ml_components, fusion_components = 0, 0, 0
        ordered_schema = {}
        node_mapping = {}
        for component in self._get_ordered_components():
            try:
                component_name = component["name"]
                component_type = component["type"]
                if component_type == "PRE_PRO":
                    component_type = "Data Source"
                elif component_type == "POST_PRO":
                    component_type = "Data Output"
                elif component_type == "FUSION":
                    fusion_components += 1
                    component_type = f"Fusion {fusion_components}"
                elif component_type == "ML":
                    ml_components += 1
                    component_type = f"ML {ml_components}"
                elif component_type == "FAAS":
                    faas_components += 1
                    component_type = f"FaaS {faas_components}"
                elif component_type == "AR_XR":
                    component_type = "AR XR"
                elif component_type == "CF":
                    continue

                if component_name in ordered_schema:
                    ordered_schema[component_name] += 1
                else:
                    ordered_schema[component_name] = 1

                node_mapping[component_name] = component_type
            except Exception as e:
                logging.warning(f"Failed to get all information for a component: {e}")

        return {"ordered_schema": ordered_schema, "node_mapping": node_mapping}

    def prepareWorkflowConfigMap(self):
        # fixme: this function needs refactoring......
        result = {
            "namespace": self.namespace,
            "datasource_requests": self.preprocessor_code,
            "s3-bucket-name": self.namespace,
            "ELASTIC_NAME": base.ELASTIC_NAME,
            "pre_processor_in": f"workflow.{self.namespace}",
            "metadata": self.metadata,
            "opensearch_url": base.OPENSEARCH_URL,
            "opensearch_auth_url": base.OPENSEARCH_AUTH_URL,
        }
        ml_counter = 0
        fusion_counter = 0
        faas_counter = 0
        has_pre_pro = False
        has_post_pro = False
        for deployment in self.yaml_message["deployment"]:
            deployment_name = deployment.get("name")
            deployment_type = deployment.get("type")
            # for every deployment
            # fixme: in case of python update to v => 10, we can use match term structure (like switch)
            if deployment_name is not None and deployment_type is not None:
                if deployment_type == "PRE_PRO":
                    result["inSituData"] = (
                        ""
                        if deployment.get("inSituData") is None
                        else deployment.get("inSituData")
                    )
                    result["inSituMeta"] = (
                        ""
                        if deployment.get("inSituMeta") is None
                        else deployment.get("inSituMeta")
                    )
                    has_pre_pro = True
                if deployment_type == "POST_PRO":
                    has_post_pro = True
                # for the ML component
                if deployment_type == "ML":
                    # one ML found
                    ml_counter += 1
                    result[deployment_type + str(ml_counter)] = deployment_name
                    result[deployment_name] = deployment_type + str(ml_counter)
                    if deployment.get("algorithm") is not None:
                        result["ML" + str(ml_counter) + "_algorithm"] = deployment.get(
                            "algorithm"
                        )
                    if deployment.get("namespace") is not None:
                        result["ML" + str(ml_counter) + "_namespace"] = deployment.get(
                            "namespace"
                        )
                    if deployment.get("serviceName") is not None:
                        result[
                            "ML" + str(ml_counter) + "_serviceName"
                            ] = deployment.get("serviceName")
                    if deployment.get("needToResize") is not None:
                        result[
                            "ML" + str(ml_counter) + "_need_to_resize"
                            ] = deployment.get("needToResize")
                    else:
                        result["ML" + str(ml_counter) + "_need_to_resize"] = "false"
                elif deployment_type == "FUSION":
                    # one FUSION found
                    fusion_counter += 1
                    result[deployment_type + str(fusion_counter)] = deployment_name
                    result[deployment_name] = deployment_type + str(fusion_counter)
                    result[
                        "FUSION" + str(fusion_counter) + "_algorithm"
                        ] = deployment.get("algorithm")
                # store also the data from the FaaS component
                elif deployment_type == "FAAS":
                    faas_counter += 1
                    result[deployment_type + str(faas_counter)] = deployment_name
                    result[deployment_name] = deployment_type + str(faas_counter)
                    result["faas_template" + str(faas_counter)] = deployment.get("template")
                    result["faas_script_text" + str(faas_counter)] = deployment.get("scriptText")
                    result["faas_required_text" + str(faas_counter)] = deployment.get("reqText")
                    result["batchSize" + str(faas_counter)] = deployment.get("batchSize")
                    # fixme: possibly to be removed
                    # result["faas_url"] = (
                    #         "http://svc-"
                    #         + deployment_name.replace(".", "-")
                    #         + "."
                    #         + base.OPENFAAS_NAMESPACE
                    #         + "."
                    #         + base.FAAS_URL_INTERNAL
                    # )
                    result["faas_endpoint"] = base.FAAS_END_POINT
                else:
                    result[deployment_type] = deployment_name
                    result[deployment_name] = deployment_type

                result[deployment_name + "_out"] = ".".join([
                    "workflow", self.namespace, deployment_name
                ])

        if ml_counter > 0:
            result["ML_occurrences"] = str(ml_counter)
        if fusion_counter > 0:
            result["FUSION_occurrences"] = str(fusion_counter)
        if faas_counter > 0:
            result["FAAS_occurrences"] = str(faas_counter)

        # creating a list that retains the order of the components
        # creating the in kafka queue
        for relation in self.yaml_message["relation"]:
            from_deployment = relation.get("from")
            to_deployment_self = relation.get("to")

            if from_deployment is not None and to_deployment_self is not None:
                result[to_deployment_self + "_in"] = ".".join([
                    "workflow", self.namespace, from_deployment
                ])

        # here we will alter the AR_XR_in topic and the CF_in topic, because
        # the post processor will point to the same queue twice,
        # the components BOTH FOLLOW the post processor.
        # fixme: this is not the correct approach and has to be revised!!!
        if ("AR_XR" in result and result["AR_XR"] is not None) and (
            "CF" in result and result["CF"] is not None
        ):
            ar_xr_uuid = result["AR_XR"]
            result[ar_xr_uuid + "_in"] = ".".join([
                "workflow", self.namespace, ar_xr_uuid
            ])

            cf_uuid = result["CF"]
            result[cf_uuid + "_in"] = ".".join([
                "workflow", self.namespace, cf_uuid
            ])

        input_error = None
        self.configMapData = result
        if not has_pre_pro:
            input_error = "Missing Data Source"
        if not has_post_pro:
            input_error = "Missing Data Output"

        if input_error is not None:
            ProvisionSvcProm.provision_successful_op()

        return self.configMapData, input_error

    def alter_config_data(self, key, new_value):
        self.configMapData[key] = new_value

    def create_config_map(self, config_map_name="eo4eu-configmap", config_data=None):
        config_map = client.V1ConfigMap(
            metadata=client.V1ObjectMeta(
                name=config_map_name, namespace=self.namespace
            ),
            data=config_data if config_data is not None else self.configMapData,
        )
        retries = 0
        while retries < 6:
            try:
                get_k8s_api_client().create_namespaced_config_map(
                    self.namespace, config_map
                )
                logging.info(f"ConfigMap '{config_map_name}' created successfully!")
                ProvisionSvcProm.provision_successful_op()
                # Notifier.success(f"ConfigMap '{config_map_name}' created successfully!", self.namespace)
            except client.ApiException as e:
                if e.status == 403 and retries < 5:
                    logging.error(
                        f"Failed to create ConfigMap '{config_map_name}'. Retrying in 5 seconds..."
                    )
                    time.sleep(5)
                    retries += 1
                else:
                    ProvisionSvcProm.provision_errors()
                    # Notifier.critical(f"Failed to create ConfigMap '{config_map_name}'. Retrying in 5 seconds...", self.namespace)
                    raise e
            return True

    def create_alert_configmap(self, config_map_name="eo4eu-alert-configmap", config_data=None):
        config_map = client.V1ConfigMap(
            metadata=client.V1ObjectMeta(
                name=config_map_name, namespace=self.namespace
            ),
            data=config_data if config_data is not None else self.configMapData,
        )
        try:
            get_k8s_api_client().create_namespaced_config_map(
                self.namespace, config_map
            )
            logging.info(f"AlertConfigMap '{config_map_name}' created successfully!")
            ProvisionSvcProm.provision_successful_op()
            # Notifier.success(f"AlertConfigMap '{config_map_name}' created successfully!", self.namespace)
        except client.ApiException as e:
            logging.error(
                f"Failed to create AlertConfigMap '{config_map_name}'. "
            )
            ProvisionSvcProm.provision_errors()
            # Notifier.error(f"Failed to create AlertConfigMap '{config_map_name}'. ", self.namespace)
            raise e
        return True
