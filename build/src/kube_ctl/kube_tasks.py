import asyncio
import base64
import json
import logging
import time
import boto3
from kubernetes import client, watch
from src.config import base
from src.datastore.direct_cluster_access import (get_k8s_api_client, get_k8s_apps_v1, get_k8s_custom, get_k8s_batch_v1)
from src.monitoring.Notifier import Notifier
from src.prometheus_utils.provision_metrics import ProvisionSvcProm


def namespace_exists(namespace, check_creation=False):
    try:
        namespace_info = get_k8s_api_client().read_namespace(namespace)
        logging.info(namespace_info)
        if check_creation:
            ProvisionSvcProm.provision_successful_op()
            # Notifier.success(f"Namespace Existance Veryfied!", namespace)
        return True
    except Exception as e:
        if "404" in str(e):
            return False
        else:
            logging.error(f"Error checking namespace: {str(e)}")
            # Notifier.error(f"Error checking namespace: {str(e)}", namespace)
            return False


def wait_for_namespace_deletion(namespace, timeout=60):
    w = watch.Watch()
    start = time.time()

    for event in w.stream(get_k8s_api_client().list_namespace, timeout_seconds=timeout):
        ns = event['object']
        if ns.metadata.name == namespace:
            if event['type'] == 'DELETED':
                logging.info(f"Namespace {namespace} deleted.")
                w.stop()
                return
        if time.time() - start > timeout:
            w.stop()
            raise Exception(f"Timeout waiting for namespace {namespace} deletion.")

def create_pvc_storage(namespace, size=100, pvc_storage_name="storage-volume"):
    pvc_params = {
        "api_version": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": client.V1ObjectMeta(name=pvc_storage_name, namespace=namespace),
        "spec": client.V1PersistentVolumeClaimSpec(
            access_modes=["ReadWriteOnce"],
            resources=client.V1ResourceRequirements(requests={"storage": f"{size}Gi"}),
        ),
    }
    pvc = client.V1PersistentVolumeClaim(**pvc_params)

    try:
        get_k8s_api_client().create_namespaced_persistent_volume_claim(namespace=namespace, body=pvc)
        ProvisionSvcProm.provision_successful_op()
        # Notifier.success(f"PVC creation success!", namespace)
    except client.ApiException as e:
        logging.fatal(f"PVC creation failed with status='{e.status}'")
        ProvisionSvcProm.provision_errors()
        # Notifier.critical(f"PVC creation failed with status='{e.status}'", namespace)


def remove_pvc_storage(namespace, pvc_storage_name="storage-volume"):
    try:
        get_k8s_api_client().delete_namespaced_persistent_volume_claim(
            name=pvc_storage_name,
            namespace=namespace,
            body=client.V1DeleteOptions(propagation_policy="Foreground"),
        )
        logging.info("PersistentVolumeClaim deleted successfully.")
        ProvisionSvcProm.provision_successful_op()
    except client.ApiException as e:
        logging.error("PVC deletion failed with status='%s'" % e.status)
        ProvisionSvcProm.provision_errors()
    return pvc_storage_name


def create_pull_secret(namespace, secret_name, domain, username, token):
    registry_data = {
        "auths": {
            domain: {
                "username": username,
                "password": token,
            }
        }
    }
    docker_config_json = base64.b64encode(
        json.dumps(registry_data).encode("utf-8")
    ).decode("utf-8")

    secret = client.V1Secret(
        api_version="v1",
        kind="Secret",
        type="kubernetes.io/dockerconfigjson",
        metadata=client.V1ObjectMeta(name=secret_name, namespace=namespace),
        data={".dockerconfigjson": docker_config_json},
    )
    try:
        get_k8s_api_client().create_namespaced_secret(
            namespace=namespace, body=secret
        )
        ProvisionSvcProm.provision_successful_op()
        # Notifier.success("ImagePull Secret creation success!", namespace)
    except client.ApiException as e:
        logging.fatal("ImagePull Secret creation failed with status='%s'" % e.status)
        ProvisionSvcProm.provision_errors()
        # Notifier.critical("ImagePull Secret creation failed with status='%s'" % e.status, namespace)
    return secret_name

def create_els_access_secret(namespace, secret_name="els-access-scr"):
    secret = client.V1Secret(
        api_version="v1",
        kind="Secret",
        metadata=client.V1ObjectMeta(name=secret_name, namespace=namespace),
        data={
            "username": base64.b64encode(base.ELASTIC_NAME.encode()).decode(),
            "password": base64.b64encode(base.ELASTIC_PASS.encode()).decode(),
        },
    )
    try:
        get_k8s_api_client().create_namespaced_secret(
            namespace=namespace, body=secret
        )
        ProvisionSvcProm.provision_successful_op()
    except client.ApiException as e:
        logging.fatal(f"Creation of {secret_name} failed with status={e.status}")
        ProvisionSvcProm.provision_errors()
    return secret_name

def create_cloudflare_secret(namespace, secret_name="cloudflare"):
    secret = client.V1Secret(
        api_version="v1",
        kind="Secret",
        metadata=client.V1ObjectMeta(name=secret_name, namespace=namespace),
        data={
            "id": base64.b64encode(base.CLOUDFLARE_ID.encode()).decode(),
            "secret": base64.b64encode(base.CLOUDFLARE_SECRET.encode()).decode(),
        },
    )
    try:
        get_k8s_api_client().create_namespaced_secret(
            namespace=namespace, body=secret
        )
        ProvisionSvcProm.provision_successful_op()
    except client.ApiException as e:
        logging.fatal(f"Creation of {secret_name} failed with status={e.status}")
        ProvisionSvcProm.provision_errors()
    return secret_name

def create_s3_access_secret(namespace, secret_name="s3-access-scr"):
    secret = client.V1Secret(
        api_version="v1",
        kind="Secret",
        metadata=client.V1ObjectMeta(name=secret_name, namespace=namespace),
        data={
            "aws_access_key_id": base.AWS_ACCESS_ID_B64,
            "aws_secret_access_key": base.AWS_ACCESS_KEY_B64,
        },
    )
    try:
        get_k8s_api_client().create_namespaced_secret(
            namespace=namespace, body=secret
        )
        ProvisionSvcProm.provision_successful_op()
        # Notifier.success(f"Creation of {secret_name} success!", namespace)
    except client.ApiException as e:
        logging.fatal(f"Creation of {secret_name} failed with status={e.status}")
        ProvisionSvcProm.provision_errors()
        # Notifier.critical(f"Creation of {secret_name} failed with status={e.status}", namespace)
    return secret_name

def eumetsat_secret(namespace, secret_name="eumetsat-scr"):
    secret = client.V1Secret(
        api_version="v1",
        kind="Secret",
        metadata=client.V1ObjectMeta(name=secret_name, namespace=namespace),
        data={
            "eumetsat_sftp_user" : base64.b64encode(base.EUMETSTAT_SFTP_USER.encode()).decode(),
            "eumetsat_sftp_pass" : base64.b64encode(base.EUMETSAT_SFTP_PASS.encode()).decode(),
            "eumetsat_sftp_user_daily" : base64.b64encode(base.EUMETSTAT_SFTP_USER_DAILY.encode()).decode(),
            "eumetsat_sftp_pass_daily" :  base64.b64encode(base.EUMETSAT_SFTP_PASS_DAILY.encode()).decode(),
        },
    )
    try:
        get_k8s_api_client().create_namespaced_secret(
            namespace=namespace, body=secret
        )
        ProvisionSvcProm.provision_successful_op()
        # Notifier.success(f"Creation of {secret_name} succeeded!", namespace)
    except client.ApiException as e:
        logging.fatal(f"Creation of {secret_name} failed with status={e.status}")
        ProvisionSvcProm.provision_errors()
        # Notifier.critical(f"Creation of {secret_name} failed with status={e.status}", namespace)
    return secret_name


def deploy_service_monitor(namespace, deployment):
    try:
        get_k8s_custom().create_namespaced_custom_object(
            group="monitoring.coreos.com",
            version="v1",
            namespace=namespace,
            plural="servicemonitors",
            body=deployment,
        )
        ProvisionSvcProm.provision_successful_op()
        # Notifier.success(f"Service monitor installed!", namespace)
    except client.ApiException as e:
        logging.error(f"Service monitor failed with status={e.status}")
        logging.error(f"Service monitor failed because {e.reason}")
        ProvisionSvcProm.provision_errors()
        # Notifier.error(f"Service monitor failed because {e.reason}", namespace)


def deploy_alertmanager_config(namespace, alertmanager_config):
    try:
        get_k8s_custom().create_namespaced_custom_object(
            group="monitoring.coreos.com",
            version="v1alpha1",
            namespace=namespace,
            plural="alertmanagerconfigs",
            body=alertmanager_config,
        )
        ProvisionSvcProm.provision_successful_op()
        # Notifier.success(f"AlertmanagerConfig deployment succeeded!", namespace)
    except client.ApiException as e:
        logging.error(f"AlertmanagerConfig deployment failed with status={e.status}")
        logging.error(f"AlertmanagerConfig deployment failed because {e.reason}")
        ProvisionSvcProm.provision_errors()
        # Notifier.error(f"AlertmanagerConfig deployment failed because {e.reason}", namespace)


def deploy_opensearch(namespace, deployment):
    try:
        get_k8s_custom().create_namespaced_custom_object(
            group="opensearch.opster.io",
            version="v1",
            namespace=namespace,
            plural="opensearchclusters",  # the correct plural is required
            body=deployment,
        )
        ProvisionSvcProm.provision_successful_op()
        # Notifier.success(f"Open Search Deployment succeeded!", namespace)
    except client.ApiException as e:
        logging.error(f"Open Search Deployment failed with status={e.status}")
        ProvisionSvcProm.provision_errors()
        # Notifier.critical(f"Open Search Deployment failed with status={e.status}", namespace)


def list_deployments(namespace):
    try:
        api_response = get_k8s_apps_v1().list_namespaced_deployment(namespace)
        for deployment in api_response.items:
            logging.info(f"Name: {deployment.metadata.name}")
            logging.info(f"Namespace: {deployment.metadata.namespace}")
            logging.info(f"Replicas: {deployment.spec.replicas}")
            logging.info(
                f"Image: {deployment.spec.template.spec.containers[0].image}"
            )
    except Exception as e:
        logging.error(
            f"Exception when calling AppsV1Api->list_namespaced_deployment: {e}"
        )
        ProvisionSvcProm.provision_errors()


def delete_deployment(namespace, deployment_name):
    try:
        get_k8s_apps_v1().delete_namespaced_deployment(
            name=deployment_name,
            namespace=namespace,
            body=client.V1DeleteOptions(propagation_policy="Foreground", grace_period_seconds=5),
        )
        logging.info(f"Deployment '{deployment_name}' deleted successfully.")
    except Exception as e:
        logging.error(f"Error deleting deployment: {str(e)}")


def delete_service(namespace, service_name, ):
    try:
        get_k8s_api_client().delete_namespaced_service(
            name=service_name,
            namespace=namespace,
            body=client.V1DeleteOptions(propagation_policy="Foreground", grace_period_seconds=5),
        )
        logging.info(f"Service '{service_name}' deleted successfully.")
    except Exception as e:
        logging.error(f"Error deleting service: {str(e)}")


def get_workflow_config_map(namespace, config_map_name="eo4eu-configmap"):
    try:
        return dict(get_k8s_api_client().read_namespaced_config_map(config_map_name, namespace).data)
    except Exception as e:
        logging.fatal(f"Error: {e}")
        return None


def patch_deployment():
    # TODO: patch any deployment for errors
    logging.info("patching things....")


def patch_bucket_name(namespace, configmap_name, new_bucket_name):
    try:
        configmap = get_k8s_api_client().read_namespaced_config_map(name=configmap_name, namespace=namespace)
        configmap.data["bucket"] = new_bucket_name
        get_k8s_api_client().replace_namespaced_config_map(name=configmap_name, namespace=namespace, body=configmap)
    except Exception as e:
        logging.error(f"Error updating ConfigMap: {e}")


async def watch_deployment(namespace, deployment_name, write_to_s3=False, backoff_time=5, tries=10):
    start_time_ms = int(time.time() * 1000)
    for _ in range(tries):
        try:
            deployment = get_k8s_apps_v1().read_namespaced_deployment(deployment_name, namespace)
            if deployment.status.available_replicas == deployment.spec.replicas:
                break
        except client.ApiException as e:
            if e.status == 404:
                logging.error(f"Deployment {deployment_name} not found!.")
                ProvisionSvcProm.provision_errors()
                # Notifier.critical(f"Deployment {deployment_name} not found to monitor!.", namespace)
                break
        except Exception as e:
            logging.error(f"An error occurred: {e}")
            ProvisionSvcProm.provision_errors()
            # Notifier.error(f"An error occurred: {e}", namespace)
            return 0
        await asyncio.sleep(backoff_time)
    else:
        logging.error(
            f"Deployment of {deployment_name} in namespace {namespace} failed after {int(time.time() * 1000) - start_time_ms}ms.")
        return -1

    logging.info(
        f"Deployment of {deployment_name} in namespace {namespace} took {int(time.time() * 1000) - start_time_ms}ms "
        f"to complete.")

    with open("results.txt", "a") as f:
        f.write(
            f"Deployment of {deployment_name} in namespace {namespace} took {int(time.time() * 1000) - start_time_ms}ms to complete.\n")

    if write_to_s3:
        resource = boto3.resource(
            "s3",
            region_name=base.REGION_NAME,
            endpoint_url=base.S3_ENDPOINT_URL,
            aws_access_key_id=base.AWS_ACCESS_ID,
            aws_secret_access_key=base.AWS_ACCESS_KEY,
        )
        resource.Bucket(base.S3_BUCKET_NAME).upload_file(
            Filename="measurements.txt", Key="faas_deploy/" + "measurements.txt"
        )
    return int(time.time() * 1000) - start_time_ms


def deploy_app(namespace, deployment):
    try:
        if deployment["kind"] == base.DEPLOYMENT_RESOURCE_TYPE:
            get_k8s_apps_v1().create_namespaced_deployment(
                body=deployment,
                namespace=namespace,
            )
        elif deployment["kind"] == base.SERVICE_RESOURCE_TYPE:
            get_k8s_api_client().create_namespaced_service(
                body=deployment,
                namespace=namespace,
            )
        elif deployment["kind"] == base.STATEFULSET_RESOURCE_TYPE:
            get_k8s_apps_v1().create_namespaced_stateful_set(
                body=deployment,
                namespace=namespace,
            )
        elif deployment["kind"] == base.JOB_RESOURCE_TYPE:  # Add support for Kubernetes Jobs
            get_k8s_batch_v1().create_namespaced_job(
                body=deployment,
                namespace=namespace,
            )

        ProvisionSvcProm.provision_successful_op()
        Notifier.success(f"{deployment['kind']} provisioning succeeded!", namespace)
    except client.ApiException as e:
        logging.fatal(f"{deployment} failed with status={e.status}")
        ProvisionSvcProm.provision_errors()
        # Notifier.critical(f"{deployment} failed with status={e.status}", namespace)
