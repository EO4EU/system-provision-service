import yaml
from src.FaaS_CICD.faas_function import OpenFaaS
from src.config import base
from src.kube_ctl.kube_tasks import deploy_app, deploy_service_monitor, deploy_opensearch, deploy_alertmanager_config
import logging


class ComponentManager:
    def __init__(self, eo4eu_kube, workflow_data, image_pull_secret):
        self.kubernetes = eo4eu_kube
        self.workflow_data = workflow_data
        self.imagePullSecret = image_pull_secret
        self.openfaas_namespace = "openfaas-fn"

    def create_faas(self):
        # before the deployment we have to create the new image
        openfaas = OpenFaaS(
            self.workflow_data["faas_script_text"],
            self.workflow_data["faas_required_text"],
            base.WORKFLOW_ID,
            self.workflow_data["FAAS"],
            self.workflow_data["faas_template"],
        )
        openfaas.faas_app_trigger_r(True)

        faas_image = (
                "registry.apps.eo4eu.eu/eo4eu/eo4eu-openfaas-operations/fass.builder/"
                + base.WORKFLOW_ID
                + ":"
                + self.workflow_data["FAAS"]
        )

        faas_function_depl = yaml.safe_load(
            open("/app/src/data/deployments/faas_deployment_required_only.yaml").read()
        )
        if faas_function_depl["metadata"]["namespace"] is not None:
            faas_function_depl["metadata"]["namespace"] = self.openfaas_namespace
        faas_function_depl["metadata"]["name"] = self.workflow_data["FAAS"].replace(
            ".", "-"
        )
        faas_function_depl["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = faas_image
        faas_function_depl["spec"]["template"]["spec"]["imagePullSecrets"][0][
            "name"
        ] = "faas.reg"

        self.update_any_labels(
            faas_function_depl,
            "faas_function",
            self.workflow_data["FAAS"].replace(".", "-"),
        )
        # this deployment must be installed as of now in the openfaas-fn namespace
        deploy_app(self.openfaas_namespace, faas_function_depl)

        # faas service
        faas_service = yaml.safe_load(
            open("/app/src/data/services/faas_service.yaml").read()
        )
        if faas_service["metadata"]["namespace"] is not None:
            faas_service["metadata"]["namespace"] = self.openfaas_namespace
        faas_service["metadata"]["name"] = "svc-" + self.workflow_data["FAAS"].replace(
            ".", "-"
        )

        self.update_any_labels(
            faas_service,
            "faas_function",
            self.workflow_data["FAAS"].replace(".", "-"),
        )
        deploy_app(self.openfaas_namespace, faas_service)
        return faas_function_depl["metadata"]["name"]

    def create_faas_proxy(self):
        faas_proxy = yaml.safe_load(
            open("/app/src/data/deployments/faas-proxy.yaml").read()
        )
        if faas_proxy["metadata"]["namespace"] is not None:
            faas_proxy["metadata"]["namespace"] = base.WORKFLOW_ID

        # determining which proxy to use
        if self.workflow_data["faas_template"] == "python3":
            image = base.FAAS_PYTHON_PROXY
            logging.info(f"Using python3 proxy")
            logging.info(f"image is : {image}")
            pull_secret = self.imagePullSecret
        else:
            image = base.JUPYTER_PROXY
            pull_secret = "faas.reg"

        # setting the image and pull secret for the required proxy
        faas_proxy["spec"]["template"]["spec"]["imagePullSecrets"][0][
            "name"
        ] = pull_secret
        faas_proxy["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = image
        logging.info(f"Deploying faas proxy")
        deploy_app(base.WORKFLOW_ID, faas_proxy)
        logging.info(f"Deployed faas proxy")
        return faas_proxy["metadata"]["name"]

    def create_faas_proxy_job(self):
        faas_proxy = yaml.safe_load(
            open("/app/src/data/jobs/faas-proxy.yaml").read()
        )
        if faas_proxy["metadata"]["namespace"] is not None:
            faas_proxy["metadata"]["namespace"] = base.WORKFLOW_ID

        # determining which proxy to use
        if self.workflow_data["faas_template"] == "python3":
            image = base.FAAS_PYTHON_PROXY
            logging.info(f"Using python3 proxy")
            logging.info(f"image is : {image}")
            pull_secret = self.imagePullSecret
        else:
            image = base.JUPYTER_PROXY
            pull_secret = "faas.reg"

        # setting the image and pull secret for the required proxy
        faas_proxy["spec"]["template"]["spec"]["imagePullSecrets"][0][
            "name"
        ] = pull_secret
        faas_proxy["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = image
        logging.info(f"Deploying faas proxy")
        deploy_app(base.WORKFLOW_ID, faas_proxy)
        logging.info(f"Deployed faas proxy")
        return faas_proxy["metadata"]["name"]

    # TODO: this is the old version of the function, it is not used for now
    def create_faas_funcs(self, occurrences):
        # for every faas proxy
        deployed_instances = 0
        for i in range(occurrences):

            faas_proxy = yaml.safe_load(
                open("/app/src/data/deployments/faas-proxy.yaml").read()
            )
            if faas_proxy["metadata"]["namespace"] is not None:
                faas_proxy["metadata"]["namespace"] = base.WORKFLOW_ID
            faas_proxy["metadata"]["name"] = "faas-proxy-" + str(i+1)

            # determining which proxy to use
            if self.workflow_data["faas_template" + str(i+1)].startswith("jupyter"):
                image = base.FAAS_JUPYTER_PROXY
                logging.info(f"Using jupyter proxy")
                logging.info(f"image is : {image}")
                pull_secret = self.imagePullSecret
            else:
                image = base.FAAS_PYTHON_PROXY
                logging.info(f"Using python3 proxy")
                logging.info(f"image is : {image}")
                pull_secret = self.imagePullSecret

            # setting the image and pull secret for the required proxy
            faas_proxy["spec"]["template"]["spec"]["imagePullSecrets"][0][
                "name"
            ] = pull_secret
            faas_proxy["spec"]["template"]["spec"]["containers"][0][
                "image"
            ] = image
            deploy_app(base.WORKFLOW_ID, faas_proxy)
            deployed_instances += 1

        return deployed_instances

    def create_faas_funcs_jobs(self, occurrences):
        # for every faas proxy
        deployed_instances = 0
        for i in range(1, occurrences + 1):
            logging.info(f"Creating FaaS-Proxy {i}")
            faas_proxy = yaml.safe_load(
                open("/app/src/data/jobs/faas-proxy.yaml").read()
            )
            if faas_proxy["metadata"]["namespace"] is not None:
                faas_proxy["metadata"]["namespace"] = base.WORKFLOW_ID
            faas_proxy["metadata"]["name"] = f"faas-proxy-{i}"

            # determining which proxy to use
            if self.workflow_data[f"faas_template{i}"].startswith("jupyter"):
                image = base.FAAS_JUPYTER_PROXY
                logging.info(f"Using jupyter proxy")
                logging.info(f"image is : {image}")
                pull_secret = self.imagePullSecret
            else:
                image = base.FAAS_PYTHON_PROXY
                logging.info(f"Using python3 proxy")
                logging.info(f"image is : {image}")
                pull_secret = self.imagePullSecret

            # setting the image and pull secret for the required proxy
            faas_proxy["spec"]["template"]["spec"]["imagePullSecrets"][0][
                "name"
            ] = pull_secret
            faas_proxy["spec"]["template"]["spec"]["containers"][0][
                "image"
            ] = image

            # Expose the node ID for prometheus monitoring
            faas_proxy["spec"]["template"]["metadata"]["labels"]["node_id"] = self.workflow_data[f"FAAS{i}"]
            faas_proxy["spec"]["template"]["metadata"]["labels"]["eo4eu_environment"] = base.EO4EU_ENVIRONMENT
            faas_proxy["spec"]["template"]["metadata"]["labels"]["workflow_monitoring"] = "true"

            deploy_app(base.WORKFLOW_ID, faas_proxy)
            deployed_instances += 1

            logging.info(f"Created FaaS-Proxy {i}")

        return deployed_instances

    def create_pre_pro(self):
        pre_processor = yaml.safe_load(
            open("/app/src/data/deployments/pre_processor.yaml").read()
        )
        if pre_processor["metadata"]["namespace"] is not None:
            pre_processor["metadata"]["namespace"] = base.WORKFLOW_ID
        pre_processor["spec"]["template"]["spec"]["imagePullSecrets"][0][
            "name"
            #     fixme: revert this change as it is temporary and wrong
        ] = self.imagePullSecret
        pre_processor['spec']['template']['metadata']['labels']['app'] = pre_processor["metadata"][
            "name"
        ]
        pre_processor["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = base.PRE_PRO_IMAGE

        deploy_app(base.WORKFLOW_ID, pre_processor)

        pre_processor_service = yaml.safe_load(
            open("/app/src/data/services/prometheus_service.yaml").read()
        )
        if pre_processor_service["metadata"]["namespace"] is not None:
            pre_processor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        pre_processor_service["metadata"]["name"] = (
                pre_processor["metadata"]["name"] + "-service"
        )
        pre_processor_service["metadata"]["labels"]["app"] = (
                pre_processor["metadata"]["name"] + "-service"
        )
        pre_processor_service["spec"]["selector"]["app"] = pre_processor["metadata"][
            "name"
        ]
        pre_processor_service["spec"]["ports"][0]["port"] = 8000
        pre_processor_service["spec"]["ports"][0]["targetPort"] = 8000
        pre_processor_service["spec"]["ports"][0]["name"] = "pre-metrics"

        deploy_app(base.WORKFLOW_ID, pre_processor_service)

        pre_processor_monitor_service = yaml.safe_load(
            open("/app/src/data/custom/prometheus-service-monitor.yaml").read()
        )
        if pre_processor_monitor_service["metadata"]["namespace"] is not None:
            pre_processor_monitor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        pre_processor_monitor_service["metadata"]["name"] = (
                pre_processor_service["metadata"]["name"] + "-monitor"
        )
        pre_processor_monitor_service["metadata"]["labels"]["app"] = (
                pre_processor_service["metadata"]["name"] + "-monitor"
        )
        pre_processor_monitor_service["spec"]["endpoints"][0][
            "port"
        ] = pre_processor_service["spec"]["ports"][0]["name"]

        pre_processor_monitor_service["spec"]["selector"]["matchLabels"][
            "app"
        ] = pre_processor_service["metadata"]["labels"]["app"]
        pre_processor_monitor_service["spec"]["namespaceSelector"]["matchNames"] = [base.WORKFLOW_ID]
        deploy_service_monitor(base.WORKFLOW_ID, pre_processor_monitor_service)
        # with open("./pre-service-monitor.yaml", 'w') as file:
        #     file.write(str(pre_processor_monitor_service))

        alertmanager_config = yaml.safe_load(
            open("/app/src/data/custom/alertmanager-config.yaml").read()
        )
        if alertmanager_config["metadata"]["namespace"] is not None:
            alertmanager_config["metadata"]["namespace"] = base.WORKFLOW_ID
        alertmanager_config["metadata"]["name"] = "alert-receiver"
        deploy_alertmanager_config(base.WORKFLOW_ID, alertmanager_config)

    def create_pre_pro_job(self):
        pre_processor = yaml.safe_load(
            open("/app/src/data/jobs/pre_processor.yaml").read()
        )
        if pre_processor["metadata"]["namespace"] is not None:
            pre_processor["metadata"]["namespace"] = base.WORKFLOW_ID
        pre_processor["spec"]["template"]["spec"]["imagePullSecrets"][0][
            "name"
            #     fixme: revert this change as it is temporary and wrong
        ] = self.imagePullSecret
        pre_processor['spec']['template']['metadata']['labels']['app'] = pre_processor["metadata"][
            "name"
        ]

        # Expose the node ID for prometheus monitoring
        pre_processor["spec"]["template"]["metadata"]["labels"]["node_id"] = self.workflow_data["PRE_PRO"]
        pre_processor["spec"]["template"]["metadata"]["labels"]["eo4eu_environment"] = base.EO4EU_ENVIRONMENT
        pre_processor["spec"]["template"]["metadata"]["labels"]["workflow_monitoring"] = "true"

        pre_processor["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = base.PRE_PRO_IMAGE

        deploy_app(base.WORKFLOW_ID, pre_processor)

        pre_processor_service = yaml.safe_load(
            open("/app/src/data/services/prometheus_service.yaml").read()
        )
        if pre_processor_service["metadata"]["namespace"] is not None:
            pre_processor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        pre_processor_service["metadata"]["name"] = (
                pre_processor["metadata"]["name"] + "-service"
        )
        pre_processor_service["metadata"]["labels"]["app"] = (
                pre_processor["metadata"]["name"] + "-service"
        )
        pre_processor_service["spec"]["selector"]["app"] = pre_processor["metadata"][
            "name"
        ]
        pre_processor_service["spec"]["ports"][0]["port"] = 8000
        pre_processor_service["spec"]["ports"][0]["targetPort"] = 8000
        pre_processor_service["spec"]["ports"][0]["name"] = "pre-metrics"

        deploy_app(base.WORKFLOW_ID, pre_processor_service)

        pre_processor_monitor_service = yaml.safe_load(
            open("/app/src/data/custom/prometheus-service-monitor.yaml").read()
        )
        if pre_processor_monitor_service["metadata"]["namespace"] is not None:
            pre_processor_monitor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        pre_processor_monitor_service["metadata"]["name"] = (
                pre_processor_service["metadata"]["name"] + "-monitor"
        )
        pre_processor_monitor_service["metadata"]["labels"]["app"] = (
                pre_processor_service["metadata"]["name"] + "-monitor"
        )
        pre_processor_monitor_service["spec"]["endpoints"][0][
            "port"
        ] = pre_processor_service["spec"]["ports"][0]["name"]

        pre_processor_monitor_service["spec"]["selector"]["matchLabels"][
            "app"
        ] = pre_processor_service["metadata"]["labels"]["app"]
        pre_processor_monitor_service["spec"]["namespaceSelector"]["matchNames"] = [base.WORKFLOW_ID]
        deploy_service_monitor(base.WORKFLOW_ID, pre_processor_monitor_service)
        # with open("./pre-service-monitor.yaml", 'w') as file:
        #     file.write(str(pre_processor_monitor_service))

        alertmanager_config = yaml.safe_load(
            open("/app/src/data/custom/alertmanager-config.yaml").read()
        )
        if alertmanager_config["metadata"]["namespace"] is not None:
            alertmanager_config["metadata"]["namespace"] = base.WORKFLOW_ID
        alertmanager_config["metadata"]["name"] = "alert-receiver"
        deploy_alertmanager_config(base.WORKFLOW_ID, alertmanager_config)

    def create_post_pro(self):
        post_processor = yaml.safe_load(
            open("/app/src/data/deployments/post_processor.yaml").read()
        )
        if post_processor["metadata"]["namespace"] is not None:
            post_processor["metadata"]["namespace"] = base.WORKFLOW_ID
        post_processor["spec"]["template"]["spec"]["imagePullSecrets"][0][
            "name"
        ] = self.imagePullSecret
        post_processor['spec']['template']['metadata']['labels']['app'] = post_processor["metadata"][
            "name"
        ]
        post_processor["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = base.POST_PRO_IMAGE

        deploy_app(base.WORKFLOW_ID, post_processor)

        post_processor_service = yaml.safe_load(
            open("/app/src/data/services/prometheus_service.yaml").read()
        )
        if post_processor_service["metadata"]["namespace"] is not None:
            post_processor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        post_processor_service["metadata"]["name"] = (
                post_processor["metadata"]["name"] + "-service"
        )
        post_processor_service["metadata"]["labels"]["app"] = (
                post_processor["metadata"]["name"] + "-service"
        )
        post_processor_service["spec"]["selector"]["app"] = post_processor["metadata"][
            "name"
        ]
        post_processor_service["spec"]["ports"][0]["port"] = 8000
        post_processor_service["spec"]["ports"][0]["targetPort"] = 8000
        post_processor_service["spec"]["ports"][0]["name"] = "post-metrics"

        deploy_app(base.WORKFLOW_ID, post_processor_service)

        post_processor_monitor_service = yaml.safe_load(
            open("/app/src/data/custom/prometheus-service-monitor.yaml").read()
        )
        if post_processor_monitor_service["metadata"]["namespace"] is not None:
            post_processor_monitor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        post_processor_monitor_service["metadata"]["name"] = (
                post_processor_service["metadata"]["name"] + "-monitor"
        )
        post_processor_monitor_service["metadata"]["labels"]["app"] = (
                post_processor_service["metadata"]["name"] + "-monitor"
        )
        post_processor_monitor_service["spec"]["endpoints"][0][
            "port"
        ] = post_processor_service["spec"]["ports"][0]["name"]

        post_processor_monitor_service["spec"]["selector"]["matchLabels"][
            "app"
        ] = post_processor_service["metadata"]["labels"]["app"]
        post_processor_monitor_service["spec"]["namespaceSelector"]["matchNames"] = [base.WORKFLOW_ID]
        deploy_service_monitor(base.WORKFLOW_ID, post_processor_monitor_service)
        with open("./post-service-monitor.yaml", 'w') as file:
            file.write(str(post_processor_monitor_service))

    def create_post_pro_job(self):
        post_processor = yaml.safe_load(
            open("/app/src/data/jobs/post_processor.yaml").read()
        )
        if post_processor["metadata"]["namespace"] is not None:
            post_processor["metadata"]["namespace"] = base.WORKFLOW_ID
        post_processor["spec"]["template"]["spec"]["imagePullSecrets"][0][
            "name"
        ] = self.imagePullSecret

        # Expose the node ID for prometheus monitoring
        post_processor["spec"]["template"]["metadata"]["labels"]["node_id"] = self.workflow_data["POST_PRO"]
        post_processor["spec"]["template"]["metadata"]["labels"]["eo4eu_environment"] = base.EO4EU_ENVIRONMENT
        post_processor["spec"]["template"]["metadata"]["labels"]["workflow_monitoring"] = "true"

        post_processor['spec']['template']['metadata']['labels']['app'] = post_processor["metadata"][
            "name"
        ]
        post_processor["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = base.POST_PRO_IMAGE

        deploy_app(base.WORKFLOW_ID, post_processor)

        post_processor_service = yaml.safe_load(
            open("/app/src/data/services/prometheus_service.yaml").read()
        )
        if post_processor_service["metadata"]["namespace"] is not None:
            post_processor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        post_processor_service["metadata"]["name"] = (
                post_processor["metadata"]["name"] + "-service"
        )
        post_processor_service["metadata"]["labels"]["app"] = (
                post_processor["metadata"]["name"] + "-service"
        )
        post_processor_service["spec"]["selector"]["app"] = post_processor["metadata"][
            "name"
        ]
        post_processor_service["spec"]["ports"][0]["port"] = 8000
        post_processor_service["spec"]["ports"][0]["targetPort"] = 8000
        post_processor_service["spec"]["ports"][0]["name"] = "post-metrics"

        deploy_app(base.WORKFLOW_ID, post_processor_service)

        post_processor_monitor_service = yaml.safe_load(
            open("/app/src/data/custom/prometheus-service-monitor.yaml").read()
        )
        if post_processor_monitor_service["metadata"]["namespace"] is not None:
            post_processor_monitor_service["metadata"]["namespace"] = base.WORKFLOW_ID
        post_processor_monitor_service["metadata"]["name"] = (
                post_processor_service["metadata"]["name"] + "-monitor"
        )
        post_processor_monitor_service["metadata"]["labels"]["app"] = (
                post_processor_service["metadata"]["name"] + "-monitor"
        )
        post_processor_monitor_service["spec"]["endpoints"][0][
            "port"
        ] = post_processor_service["spec"]["ports"][0]["name"]

        post_processor_monitor_service["spec"]["selector"]["matchLabels"][
            "app"
        ] = post_processor_service["metadata"]["labels"]["app"]
        post_processor_monitor_service["spec"]["namespaceSelector"]["matchNames"] = [base.WORKFLOW_ID]
        deploy_service_monitor(base.WORKFLOW_ID, post_processor_monitor_service)
        with open("./post-service-monitor.yaml", 'w') as file:
            file.write(str(post_processor_monitor_service))

    def create_els(self):
        elastic_search_service = yaml.safe_load(
            open("/app/src/data/services/elastic_search.yaml")
        )
        if elastic_search_service["metadata"]["namespace"] is not None:
            elastic_search_service["metadata"]["namespace"] = base.WORKFLOW_ID

        deploy_app(base.WORKFLOW_ID, elastic_search_service)
        elastic_search = yaml.safe_load(
            open("/app/src/data/statefulsets/elastic_search.yaml")
        )
        if elastic_search["metadata"]["namespace"] is not None:
            elastic_search["metadata"]["namespace"] = base.WORKFLOW_ID

        for container in elastic_search["spec"]["template"]["spec"]["containers"]:
            if container["name"] == "elasticsearch":
                for env_var in container["env"]:
                    if env_var["name"] == "ELASTIC_PASSWORD":
                        env_var["value"] = base.ELASTIC_PASS

        deploy_app(base.WORKFLOW_ID, elastic_search)

    def create_opensearch(self):
        opensearch = yaml.safe_load(open("/app/src/data/custom/opensearch.yaml"))
        if opensearch["metadata"]["namespace"] is not None:
            opensearch["metadata"]["namespace"] = base.WORKFLOW_ID
        deploy_opensearch(opensearch, base.WORKFLOW_ID)

    def update_any_labels(self, yaml_file, key_val, new_value):
        if isinstance(yaml_file, dict):
            for key, value in yaml_file.items():
                if key == key_val:
                    yaml_file[key] = new_value
                elif isinstance(value, (dict, list)):
                    self.update_any_labels(value, key_val, new_value)
