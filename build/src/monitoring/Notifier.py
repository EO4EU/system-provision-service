from eo4eu_comm_utils.comms import Dispatcher, MonitoringComm
from src.comms.kafka_producer import KafkaProducer
from src.config.base import SYS_EDITOR_ACK, CONFIG_KAFKA_PRODUCER, COMPONENT_NAME, PROVISION_NAMESPACE


class Notifier:
    _producer = KafkaProducer(SYS_EDITOR_ACK, CONFIG_KAFKA_PRODUCER)

    _monitor = Dispatcher.one(MonitoringComm(
        producer=_producer,
        component_name="Provision-Service",
    ))

    @classmethod
    def info(cls, info, workflow_id):
        cls._monitor.info(info, workflow_name=workflow_id)

    @classmethod
    def error(cls, error, workflow_id):
        cls._monitor.error(error, workflow_name=workflow_id)

    @classmethod
    def success(cls, success, workflow_id):
        cls._monitor.info(success, workflow_name=workflow_id)

    @classmethod
    def critical(cls, critical, workflow_id):
        cls._monitor.critical(critical, workflow_name=workflow_id)
