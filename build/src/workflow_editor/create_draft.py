import json
import logging

from src.comms.kafka_producer import KafkaProducer
from src.datastore.direct_cluster_access import getLocalConfigMap

config_kafka_producer = {
    "bootstrap.servers": getLocalConfigMap("kafka", "provision-handler")[
        "internal_bootstrap_servers"
    ],
    "client.id": "eo4eu",
    "api.version.fallback.ms": 0,
    "security.protocol": "SSL",
}

logging.basicConfig(level=logging.INFO)
produce = KafkaProducer("dsl-service-create-workflow", config_kafka_producer)
key_send = "dsl"
dsl_message = {
    "name": "nek-2s",
    "query": "aW1wb3J0IGNkc2FwaQoKYyA9IGNkc2FwaS5DbGllbnQoKQoKYy5yZXRyaWV2ZSgKJ0dsb2JhbCBiaW9jbGltYXRpYyBpbmRpY2F0b3JzIGZyb20gMTk1MCB0byAyMTAwIGRlcml2ZWQgZnJvbSBjbGltYXRlIHByb2plY3Rpb25zJywKewonZGVyaXZlZF92YXJpYWJsZSc6ICdtb250aGx5X3N1bScsCidlbnNlbWJsZV9tZW1iZXInOiAncjFpMXAxJywKJ2V4cGVyaW1lbnQnOiAncmNwOF81JywKJ21vZGVsJzogJ2dmZGxfZXNtMm0nLAondGVtcG9yYWxfYWdncmVnYXRpb24nOiAnbW9udGhseScsCid2YXJpYWJsZSc6IFsnZnJvc3RfZGF5cycsJ2dyb3dpbmdfZGVncmVlX2RheXMnLF0sCid2ZXJzaW9uJzogJzEuMCcsCidmb3JtYXQnOiAnemlwJywKfSwKJ2Rvd25sb2FkLnppcCcp",
    "userId": "",
}
response = produce.send_message(key_send, json.dumps(dsl_message))
