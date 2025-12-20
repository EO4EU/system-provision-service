import logging

from src.comms.kafka_consumer import KafkaConsumer
from src.datastore.direct_cluster_access import getLocalConfigMap
from src.kube_ctl import provision_manager

logging.basicConfig(level=logging.INFO)

config_kafka = {
    "bootstrap.servers": getLocalConfigMap("kafka", "provision-handler")[
        "bootstrap_servers"
    ],
    "client.id": "eo4eu",
    "api.version.fallback.ms": 0,
    "security.protocol": "SSL",
}


def test_kafka_ml():
    consumer = KafkaConsumer(
        ["system.ml"],
        config_kafka,
        print_msg,
    )
    consumer.consume()


def print_msg(msg):
    while True:
        if msg is not None:
            logging.info(msg)
            print(msg)
            assert True
