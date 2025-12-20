import logging
import os
import hvac
import yaml
from kubernetes import client, config

file = "./wekeo-eo4eu-dev.yaml"


def load_configuration(secret_name="kube-config", namespace="provision-handler"):
    vault_url = os.getenv("VAULT_URL")
    approle_role_id = os.getenv("APP_ROLE_ID")
    approle_secret_id = os.getenv("APP_SECRET_ID")
    hvac_client = hvac.Client(url=vault_url)

    debug_value = os.environ.get('DEBUG')

    # Authenticate using AppRole
    login_response = hvac_client.auth.approle.login(
        role_id=approle_role_id,
        secret_id=approle_secret_id,
        mount_point="provision-handler",
    )
    if "auth" in login_response and "client_token" in login_response["auth"]:
        client.token = login_response["auth"]["client_token"]
    else:
        raise ValueError("Authentication failed")
    custom_mount_point = "kubeconfigs"
    secret_path = "wekeo2-eo4eu-dev-config" if debug_value == "true" else "cineca-eo4eu-ope-config"

    secret_response = hvac_client.secrets.kv.v2.read_secret_version(
        mount_point=custom_mount_point, path=secret_path
    )
    config_file = yaml.safe_load(secret_response["data"]["data"]["kubeconfig"])

    if debug_value is not None and debug_value.lower() == 'true':
        logging.info("====================   DEBUG mode is enabled, switching context   ====================")
        config.load_kube_config_from_dict(config_file, context="wekeo2-eo4eu-dev")
        return

    config.load_kube_config_from_dict(config_file, context="cineca-eo4eu-ope")


def getLocalConfigMap(name, namespace):
    load_configuration()
    return (
        get_k8s_api_client()
        .read_namespaced_config_map(name, namespace, pretty=True)
        .data
    )


def getLocalSecret(name, namespace):
    scr = get_k8s_api_client().read_namespaced_secret(name, namespace, pretty=True).data
    return scr


def get_k8s_api_client():
    return client.CoreV1Api()


def get_k8s_apps_v1():
    return client.AppsV1Api()


def get_k8s_networking():
    return client.NetworkingV1Api()


def get_k8s_custom():
    return client.CustomObjectsApi()

def get_k8s_batch_v1():
    return client.BatchV1Api()
