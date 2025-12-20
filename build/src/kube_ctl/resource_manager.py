import random
import string

from src.config import base
from src.kube_ctl.kube_tasks import (create_pvc_storage, create_pull_secret, create_els_access_secret,
                                     create_s3_access_secret, eumetsat_secret, create_cloudflare_secret)
from src.datastore.direct_cluster_access import getLocalConfigMap

kafka_configuration = {
    "internal_bootstrap_servers": getLocalConfigMap("kafka", "provision-handler")[
        "internal_bootstrap_servers"
    ],
}

kibana_config = {
    "kibana.yml": """
    server.name: kibana
    server.host: 0.0.0.0
    elasticsearch.hosts: [ "http://elasticsearch:9200" ]
    monitoring.ui.container.elasticsearch.enabled: true
    elasticsearch.username: elastic
    elasticsearch.password: changeme
    """
}


class resource_manager:
    def __init__(self, kubernetes_instance):
        self.kubernetes_instance = kubernetes_instance

    def create_s3_secret(self):
        return create_s3_access_secret(base.WORKFLOW_ID)

    def create_eumetsat_secret(self):
        return eumetsat_secret(base.WORKFLOW_ID)

    def create_faas_cloudflare_secret(self):
        return create_cloudflare_secret(base.WORKFLOW_ID)

    def create_els_secret(self):
        # letters = string.ascii_lowercase
        # new_password = "".join(random.choice(letters) for i in range(base.CREDS_LENGTH))
        # base.ELASTIC_PASS = new_password
        return create_els_access_secret(base.WORKFLOW_ID)

    def create_image_pull_secret(self):
        #  fixme: remove the call below as deprecated registry is used
        # create_pull_secret(base.WORKFLOW_ID, "pcomp.reg", base.OLD_REGISTRY_DOMAIN, base.OLD_USERNAME, base.OLD_TOKEN)
        return create_pull_secret(base.WORKFLOW_ID, "eo4eu.reg", base.REGISTRY_DOMAIN, base.USERNAME, base.TOKEN)

    def create_storage_volumes(self):
        return create_pvc_storage(base.WORKFLOW_ID)

    def create_configmaps(self):
        datasources = {
            "credsADAMKey": base.ADAM_KEY,
            "credsADAMUrl": base.ADAM_URL,
            "credsADSKey": base.ADS_KEY,
            "credsADSUrl": base.ADS_URL,
            "credsCDSKey": base.CDS_KEY,
            "credsCDSUrl": base.CDS_URL,
            "credsDDSKey": base.DDS_KEY,
            "credsDDSUrl": base.DDS_URL,
            "credsDestinEEmail": base.DE_USER_EMAIL,
            "credsDestinEKey": base.DE_API_KEY,
            "credsSentinelhubClientID": base.SENTINELHUB_CLIENT_ID,
            "credsSentinelhubClientSecret": base.SENTINELHUB_CLIENT_SECRET,
        }
        s3_access = {
            "endpoint_url": base.S3_ENDPOINT_URL,
            "region_name": base.REGION_NAME,
            "resource_type": base.RESOURCE_TYPE,
            "aws_access_key_id": base.AWS_ACCESS_ID,
            "aws_secret_access_key": base.AWS_ACCESS_KEY,
        }
        self.kubernetes_instance.create_config_map()
        self.kubernetes_instance.create_config_map("datasources-config", datasources)
        self.kubernetes_instance.create_config_map("kafka", kafka_configuration)
        s3_conf = {
            "bucket": base.S3_BUCKET_NAME,
        }
        self.kubernetes_instance.create_config_map("s3", s3_conf)
        self.kubernetes_instance.create_config_map("s3-access", s3_access)
        self.kubernetes_instance.create_config_map("kibana-config", kibana_config)


