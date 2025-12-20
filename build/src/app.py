import logging
import logging.config
import threading
from src.comms.kafka_consumer import KafkaConsumer
from src.config.initialize import initialize_base
from src.kube_ctl import provision_manager
from src.config import base
from src.healthCheck.tcp_probe import health_check_server
from src.kube_ctl.workflow_manager import delete_resources


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
logging.basicConfig(level=logging.INFO, format="%(threadName)s: %(message)s", force=True)


def run():

    tcp_thread = threading.Thread(target=health_check_server, daemon=True)
    tcp_thread.start()

    initialize_base()

    dsl_consumer = KafkaConsumer(
        [base.SYSTEM_DSL_TOPIC],
        base.CONFIG_KAFKA_CONSUMER,
        provision_manager.ProvisionService(),
    )
    consume_thread = threading.Thread(target=dsl_consumer.consume, daemon=False)
    consume_thread.start()

    cleanup_consumer = KafkaConsumer(
        [base.CLEANUP_TOPIC],
        base.CONFIG_KAFKA_CONSUMER,
        delete_resources,
    )
    cleanup_thread = threading.Thread(target=cleanup_consumer.consume, daemon=False)
    cleanup_thread.start()

    consume_thread.join()
    cleanup_thread.join()



if __name__ == "__main__":
    run()
