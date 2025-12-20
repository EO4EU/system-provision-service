import json
import logging

from src.comms.kafka_producer import KafkaProducer
from src.datastore.direct_cluster_access import getLocalConfigMap

config_kafka_producer = {
    "bootstrap.servers": getLocalConfigMap("kafka", "provision-handler")[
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
    msg_send = "Test message ok lala"
    response = produce.send_message(key_send, msg_send)
    assert True  # add assertion here
