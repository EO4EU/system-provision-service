from src.datastore.direct_cluster_access import getLocalConfigMap

IN_DEV_MODE = False

EO4EU_ENVIRONMENT = "prod"

CONFIG_KAFKA_CONSUMER = {
    "bootstrap.servers": getLocalConfigMap("kafka", "provision-handler")[
        "internal_bootstrap_servers"
    ],
    "client.id": "provision-service",
    "api.version.fallback.ms": 0,
    "group.id": "provision-service",
    "enable.auto.commit": False,
    "auto.offset.reset": "latest",
}

CONFIG_KAFKA_PRODUCER = {
    "bootstrap.servers": getLocalConfigMap("kafka", "provision-handler")[
        "internal_bootstrap_servers"
    ],
    "client.id": "provision-service",
    "api.version.fallback.ms": 0,
}

COMPONENT_NAME = "Provision-Service"

CLUSTER_PROJECT_ID = ""

RUNNING_STATE = "published"
STOPPING_STATE = "stopping"
ERROR_STATE = "error"

MONITORING_NOTIFICATION_TOPIC = "monitoring.notify"

SYS_FUSION_TOPIC = "system.fusion"

SYS_ML_TOPIC = "system.ml"

SYS_XR_TOPIC = "system.xr"

SYS_CFS_TOPIC = "system.cfs"

SYS_EDITOR_ACK = "system.provision-result"

SYS_INITIATE_WORKFLOW = "system.preprocessor"

SYS_COMMS_TOPIC = "system.communications"

SYS_COMMS_WORKFLOW_TOPIC = "system.communications.workflow"

SYS_S3_TOPIC = "system.communications.s3"

SYSTEM_DSL_TOPIC = "system.dsl"

SYSTEM_REGISTRY_TOPIC = "system.registry"

MONITORING_TOPIC = "monitoring.notify"

CLEANUP_TOPIC = "system.cleanup"

WORKFLOW_ID = "workflow_id"
S3_BUCKET_NAME = "bucket-name"

CREDS_LENGTH = 20

PRE_PRO_IMAGE = "registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/pre-pro:prod"
POST_PRO_IMAGE = "registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/post-pro:prod"
JUPYTER_PROXY = "registry.apps.eo4eu.eu/eo4eu/eo4eu-openfaas-operations/jupyter-proxy"
FAAS_PROXY = "gitpcomp.di.uoa.gr:5050/pcomp/eo4eu/systems/provision/openfaas-functions"

FAAS_PYTHON_PROXY = "registry.apps.eo4eu.eu/eo4eu/eo4eu-openfaas-operations/faas-proxy/python:prod"
FAAS_JUPYTER_PROXY = "registry.apps.eo4eu.eu/eo4eu/eo4eu-openfaas-operations/faas-proxy/jupyter:prod"
FAAS_END_POINT = "http://faas-operator-service.faas.svc.cluster.local:80"
FAAS_DEV_END_POINT = FAAS_END_POINT
# FAAS_END_POINT = "https://dev.pcomp.gr/faas/production"
# FAAS_DEV_END_POINT = "https://dev.pcomp.gr/faas/development"

FAAS_URL_PREFIX = "https://faasgw.apps.eo4eu.eu/function/"

FAAS_URL_INTERNAL = "svc.cluster.local:8080"

PROVISION_NAMESPACE = "provision-handler"
OPENFAAS_NAMESPACE = "openfaas-fn"

CLOUDFLARE_ID = ""
CLOUDFLARE_SECRET = ""

OPENSEARCH_USERNAME = ""
OPENSEARCH_PASSWORD = ""
OPENSEARCH_CLIENT_ID = ""
OPENSEARCH_CLIENT_SECRET = ""
OPENSEARCH_AUTH_URL = "https://auth.apps.eo4eu.eu/auth/realms/EO4EU/protocol/openid-connect/token"
OPENSEARCH_URL = "https://wekeo2-eo4eu-dev-opensearch-cluster.opensearch-system.svc.cluster.local:9200"

DEPLOYMENT_API_GROUP = "apps"
DEFAULT_API_GROUP = ""
API_VERSION = "v1"
POD_RESOURCE_TYPE = "Pod"
SERVICE_RESOURCE_TYPE = "Service"
CONFIG_RESOURCE_TYPE = "ConfigMap"
SECRET_RESOURCE_TYPE = "Secret"
DEPLOYMENT_RESOURCE_TYPE = "Deployment"
STATEFULSET_RESOURCE_TYPE = "StatefulSet"
JOB_RESOURCE_TYPE = "Job"

S3_ENDPOINT_URL = ""
RESOURCE_TYPE = ""
REGION_NAME = ""
AWS_ACCESS_ID_B64 = ""
AWS_ACCESS_KEY_B64 = ""
AWS_ACCESS_ID = ""
AWS_ACCESS_KEY = ""
ADAM_KEY = ""
ADAM_URL = ""
ADS_KEY = ""
ADS_URL = ""
CDS_KEY = ""
CDS_URL = ""
DDS_KEY = ""
DDS_URL = ""
DE_USER_EMAIL = ""
DE_API_KEY = ""
ELASTIC_NAME = ""
ELASTIC_PASS = ""
ELASTIC_HOST = ""
REGISTRY_DOMAIN = ""
USERNAME = ""
TOKEN = ""

OLD_REGISTRY_DOMAIN = ""
OLD_USERNAME = ""
OLD_TOKEN = ""

SENTINELHUB_CLIENT_ID = ""
SENTINELHUB_CLIENT_SECRET = ""

EUMETSAT_SFTP_PASS = ""
EUMETSTAT_SFTP_USER = ""
EUMETSTAT_SFTP_USER_DAILY = ""
EUMETSAT_SFTP_PASS_DAILY = ""
