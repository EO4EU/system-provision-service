import logging

from src.comms.kafka_producer import KafkaProducer
from src.datastore.direct_cluster_access import getConfigMap

config_kafka_producer = {
    "bootstrap.servers": getConfigMap("kafka", "provision-handler")[
        "bootstrap_servers"
    ],
    "client.id": "eo4eu",
    "api.version.fallback.ms": 0,
    "security.protocol": "SSL",
}


def test_kafka_connectivity_2():
    logging.basicConfig(level=logging.INFO)
    # produce = KafkaProducer("system.dsl")
    produce = KafkaProducer("system.fusion", config_kafka_producer)
    key_send = "Kube"

    ML_message = {
        "Topics": {
            "in": "workflow.HHHsdasdawsdas145.N5bbd4d6e-4745-425c-9fe9-22f27f18d729",
            "out": "workflow.HHHsdasdawsdas145.Nea7f33a7-f862-42d4-8631-6c9fa40c6180",
        },
        "S3_bucket": {
            "resource_type": "s3",
            "region_name": "us-east-1",
            "endpoint_url": "https://ecmwf.dpi.wekeo.eu:8080",
            "aws_access_key_id": "",
            "aws_secret_access_key": "",
        },
        "ML": {
            "ServiceName": "compression-code-to-image",
            "Namespace": "test-bigearthnet",
        },
    }
    # json_fusion = json.dumps(fusion_message, indent=4)
    # print(type(json_fusion))
    produce.send_message(key_send, ML_message)
    assert True  # add assertion here
