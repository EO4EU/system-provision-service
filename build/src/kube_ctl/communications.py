import json
#communications.py
from src.comms.kafka_producer import KafkaProducer
from src.communication_messages.prepare_topics import (
    create_topic_req,
    delete_topic_req,
    create_s3_bucket_rq,
    delete_s3_bucket_rq,
)
from src.communication_messages.prepare_messages import fusion_termination, prepare_fusion_message, ml_termination, \
    prepare_ml_messages, prepare_cfs_message, prepare_ar_xr_message, prepare_wfe_ack, prepare_start_pre_pro, \
    update_registry_msg, workflow_notification_msg, delete_notification_msg, terminate_ar_xr_message, delete_wfe_ack
from src.config import base
from src.prometheus_utils.provision_metrics import ProvisionSvcProm


class ProvisionCommunications:
    def __init__(self, workflow_data=None):
        self._worklow_created = False
        self._workflow_data = workflow_data
        self._workflow_name = None
        self.kafka_producer = KafkaProducer(base.SYS_EDITOR_ACK, base.CONFIG_KAFKA_PRODUCER)

    def set_workflow_created(self, created):
        self._workflow_created = created

    def set_workflow_data(self, workflow_data):
        self._workflow_data = workflow_data

    def set_workflow_name(self, workflow_name):
        self._workflow_name = workflow_name

    def set_topic_name(self, topic_name):
        self.kafka_producer.set_topic(topic_name)

    def create_workflow_topics(self):
        topic_names = {
            topic_name
            for key, topic_name in self._workflow_data.items()
            if key.endswith("_out") or key.endswith("_in")
        }
        topic_names.add(self._workflow_data["pre_processor_in"])

        # if "AR_XR" in self._workflow_data and self._workflow_data["AR_XR"] is not None:
        #     ar_xr_value = self._workflow_data["AR_XR"]
        #     components.update({f"{ar_xr_value}_in": ar_xr_value})
        # if "CF" in self._workflow_data and self._workflow_data["CF"] is not None:
        #     cf_value = self._workflow_data["CF"]
        #     components.update({f"{cf_value}_in": cf_value})

        for topic_name in topic_names:
            self.set_topic_name(base.SYS_COMMS_TOPIC)
            self.kafka_producer.send_message(
                "topics", json.dumps(create_topic_req(topic_name))
            )
            ProvisionSvcProm.outgoing_messages_counter()
            # Notifier.success("Topic created", f"Topic {topic_name} created")

    def cleanup_workflow_topics(self, workflow_id: str):
        self.set_topic_name(base.SYS_COMMS_WORKFLOW_TOPIC)
        self.kafka_producer.send_message(
            "topics", json.dumps({
                "workflow_id": workflow_id,
                "operation": "cleanup",
            })
        )
        ProvisionSvcProm.outgoing_messages_counter()

    def remove_workflow_topics(self):
        components = {
            key: topic_name
            for key, topic_name in self._workflow_data.items()
            if key.endswith("_out")
        }
        components.update({"pre_processor_in": self._workflow_data["pre_processor_in"]})
        if "AR_XR" in self._workflow_data and self._workflow_data["AR_XR"] is not None:
            ar_xr_value = self._workflow_data["AR_XR"]
            components.update({f"{ar_xr_value}_in": ar_xr_value})
        if "CF" in self._workflow_data and self._workflow_data["CF"] is not None:
            cf_value = self._workflow_data["CF"]
            components.update({f"{cf_value}_in": cf_value})

        for key, topic_name in components.items():
            self.set_topic_name(base.SYS_COMMS_TOPIC)
            self.kafka_producer.send_message(
                "topics", json.dumps(delete_topic_req(topic_name))
            )
            ProvisionSvcProm.outgoing_messages_counter()

    def create_s3_bucket(self):
        self.set_topic_name(base.SYS_S3_TOPIC)
        self.kafka_producer.send_message(
            "s3", json.dumps(create_s3_bucket_rq(base.S3_BUCKET_NAME))
        )

    def delete_s3_bucket(self):
        self.set_topic_name(base.SYS_S3_TOPIC)
        self.kafka_producer.send_message(
            "s3", json.dumps(delete_s3_bucket_rq(base.S3_BUCKET_NAME))
        )

    def manage_fusion_engine(self, status=base.RUNNING_STATE):
        if self._workflow_data is None:
            return
        if status is base.STOPPING_STATE:
            fusion_messages = fusion_termination(self._workflow_data)
        else:
            fusion_messages = prepare_fusion_message(self._workflow_data)
        if fusion_messages is not None:
            self.set_topic_name(base.SYS_FUSION_TOPIC)
            for fusion_message in fusion_messages:
                if fusion_message is not None:
                    self.kafka_producer.send_message(
                        "fusion", json.dumps(fusion_message)
                    )
                    ProvisionSvcProm.outgoing_messages_counter()
            return "Done"
        else:
            return None

    def manage_ml(self, status=base.RUNNING_STATE):
        if self._workflow_data is None:
            return
        if status is base.STOPPING_STATE:
            ml_messages = ml_termination(self._workflow_data)
        else:
            ml_messages = prepare_ml_messages(self._workflow_data)
        if ml_messages is not None:
            self.set_topic_name(base.SYS_ML_TOPIC)
            for message in ml_messages:
                if message is not None:
                    self.kafka_producer.send_message("ml", json.dumps(message))
                    ProvisionSvcProm.outgoing_messages_counter()
            return "Done"
        else:
            return None

    def initiate_cfs(self):
        cfs_message = prepare_cfs_message(self._workflow_data)
        if cfs_message is not None:
            self.set_topic_name(base.SYS_CFS_TOPIC)
            self.kafka_producer.send_message("cfs", json.dumps(cfs_message))
            ProvisionSvcProm.outgoing_messages_counter()
            return "Done"
        else:
            return None

    def manage_ar_xr(self, status = base.RUNNING_STATE):
        if status is base.STOPPING_STATE:
            xr_message = terminate_ar_xr_message(self._workflow_name)
        else:
            xr_message = prepare_ar_xr_message(self._workflow_data)
        if xr_message is not None:
            self.set_topic_name(base.SYS_XR_TOPIC)
            self.kafka_producer.send_message("ar_xr", json.dumps(xr_message))
            ProvisionSvcProm.outgoing_messages_counter()
            return "Done"
        else:
            return None

    def wfe_ack(self, reason=None):
        dsl_ack_msg = prepare_wfe_ack(
            self._workflow_name, self._workflow_created, reason
        )
        if dsl_ack_msg is not None:
            self.set_topic_name(base.SYS_EDITOR_ACK)
            self.kafka_producer.send_message("ack", json.dumps(dsl_ack_msg))
            ProvisionSvcProm.outgoing_messages_counter()
        return

    def wfe_delete_ack(self, workflow_name):
        delete_ack_msg = delete_wfe_ack(workflow_name)
        if delete_ack_msg is not None:
            self.set_topic_name(base.SYS_EDITOR_ACK)
            self.kafka_producer.send_message("ack", json.dumps(delete_ack_msg))
            ProvisionSvcProm.outgoing_messages_counter()
        return

    def start_pre_pro(self):
        pre_processor_msg = prepare_start_pre_pro(self._workflow_data)
        if pre_processor_msg is not None:
            self.set_topic_name(self._workflow_data["pre_processor_in"])
            self.kafka_producer.send_message(
                "pre-processor", json.dumps(pre_processor_msg)
            )
        return

    def update_registry(self, state):
        update_msg = update_registry_msg(self._workflow_data, state)
        if update_msg is not None:
            self.set_topic_name(base.SYSTEM_REGISTRY_TOPIC)
            self.kafka_producer.send_message(
                "registry", json.dumps(update_msg)
            )
        return

    def workflow_notification(self, notification_data: dict):
        notification_msg = workflow_notification_msg(self._workflow_data, notification_data)
        if notification_msg is not None:
            self.set_topic_name(base.MONITORING_NOTIFICATION_TOPIC)
            self.kafka_producer.send_message(
                "registry", json.dumps(notification_msg)
            )
        return

    def delete_notification(self):
        notification_msg = delete_notification_msg(self._workflow_data)
        if notification_msg is not None:
            self.set_topic_name(base.MONITORING_NOTIFICATION_TOPIC)
            self.kafka_producer.send_message(
                "registry", json.dumps(notification_msg)
            )
        return
