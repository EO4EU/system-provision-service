import logging
import time

from kubernetes import client, watch

from src.datastore.direct_cluster_access import getLocalConfigMap

logging.basicConfig(level=logging.INFO)


def test_get_configs_s3():
    response = getLocalConfigMap("s3-access", "provision-handler")
    print(response["access_key_id"])
    assert response is not None


def test_measurement():
    watcher = watch.Watch()
    k8s_apps_v1 = client.AppsV1Api()
    time_accuracy = 2
    namespace = "56152c61-fcfe-4f64-8d52-c9cb031261eb"
    deployment_name = "faas_proxy"
    start_time = time.time()
    end_time = time.time()
    for event in watcher.stream(
        k8s_apps_v1.list_namespaced_deployment,
        namespace=namespace,
    ):
        deployment = event["object"]
        if deployment.metadata.name == deployment:
            if deployment.status.available_replicas == deployment.status.replicas:
                end_time = time.time()
                break
    deployment_time = end_time - start_time
    time_format = f"{{:.{time_accuracy}f}}"
    formatted_deployment_time = time_format.format(deployment_time)
    logging.info(
        f"Deployment '{deployment_name}' successfully deployed in {formatted_deployment_time} seconds."
    )
