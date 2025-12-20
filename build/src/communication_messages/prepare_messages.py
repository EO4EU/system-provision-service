from datetime import datetime, timezone
#prepare messages for the different components
from src.config import base


def fusion_termination(workflow_data):
    fusion_messages = []
    if (
            "FUSION_occurrences" in workflow_data
            and workflow_data["FUSION_occurrences"] is not None
    ):
        fusion_message = {
            "workflow_name": workflow_data["namespace"],
            "workflow_status": base.STOPPING_STATE,
            "Topics": {
                "in": "",
                "out": "",
            },
            "S3_bucket": {
                "s3-bucket-name": workflow_data["namespace"],
                "resource_type": "",
                "region_name": "",
                "endpoint_url": "",
                "aws_access_key_id": "",
                "aws_secret_access_key": "",
            },
            "Fusion": {
                "algorithm": [""],
            },
        }
        fusion_messages.append(fusion_message)
    return fusion_messages


def prepare_fusion_message(workflow_data):
    if (
            "FUSION_occurrences" in workflow_data
            and workflow_data["FUSION_occurrences"] is not None
    ):
        fusion_messages = []
        for i in range(1, int(workflow_data["FUSION_occurrences"]) + 1):
            fusion_uuid = workflow_data["FUSION" + str(i)]
            fusion_in = workflow_data[fusion_uuid + "_in"]
            fusion_out = workflow_data[fusion_uuid + "_out"]
            fusion_message = {
                "workflow_name": workflow_data["namespace"],
                "workflow_status": base.RUNNING_STATE,
                "Topics": {
                    "in": fusion_in,
                    "out": fusion_out,
                },
                "S3_bucket": {
                    "s3-bucket-name": workflow_data["s3-bucket-name"],
                    "resource_type": base.RESOURCE_TYPE,
                    "region_name": base.REGION_NAME,
                    "endpoint_url": base.S3_ENDPOINT_URL,
                    "aws_access_key_id": base.AWS_ACCESS_ID,
                    "aws_secret_access_key": base.AWS_ACCESS_KEY,
                },
                "Fusion": {
                    "algorithm": [workflow_data["FUSION" + str(i) + "_algorithm"]],
                },
            }
            fusion_messages.append(fusion_message)
        return fusion_messages
    return None


def ml_termination(workflow_data):
    if (
            "ML_occurrences" in workflow_data
            and workflow_data["ML_occurrences"] is not None
    ):
        ml_messages = []
        for i in range(1, int(workflow_data["ML_occurrences"]) + 1):
            ml_uuid = workflow_data["ML" + str(i)]
            ml_in = workflow_data[ml_uuid + "_in"]
            ml_out = workflow_data[ml_uuid + "_out"]
            ml_message = {
                "workflow_name": workflow_data["namespace"],
                "workflow_status": base.STOPPING_STATE,
                "Topics": {
                    "in": ml_in,
                    "out": "",
                },
                "S3_bucket": {
                    "s3-bucket-name": workflow_data["s3-bucket-name"],
                    "resource_type": "",
                    "region_name": "",
                    "endpoint_url": "",
                    "aws_access_key_id": "",
                    "aws_secret_access_key": "",
                },
                "ML": {
                    "component_name": ml_uuid,
                    "ServiceName": "",
                    "Namespace": workflow_data["ML" + str(i) + "_namespace"],
                    "need-to-resize": "",
                },
            }
            ml_messages.append(ml_message)
        return ml_messages


def prepare_ml_messages(workflow_data):
    if (
            "ML_occurrences" in workflow_data
            and workflow_data["ML_occurrences"] is not None
    ):
        ml_messages = []
        for i in range(1, int(workflow_data["ML_occurrences"]) + 1):
            ml_uuid = workflow_data["ML" + str(i)]
            ml_in = workflow_data[ml_uuid + "_in"]
            ml_out = workflow_data[ml_uuid + "_out"]
            ml_message = {
                "workflow_name": workflow_data["namespace"],
                "workflow_status": base.RUNNING_STATE,
                "Topics": {
                    "in": ml_in,
                    "out": ml_out,
                },
                "S3_bucket": {
                    "s3-bucket-name": workflow_data["s3-bucket-name"],
                    "resource_type": base.RESOURCE_TYPE,
                    "region_name": base.REGION_NAME,
                    "endpoint_url": base.S3_ENDPOINT_URL,
                    "aws_access_key_id": base.AWS_ACCESS_ID,
                    "aws_secret_access_key": base.AWS_ACCESS_KEY,
                },
                "ML": {
                    "component_name": ml_uuid,
                    "ServiceName": workflow_data["ML" + str(i) + "_serviceName"],
                    "Namespace": workflow_data["ML" + str(i) + "_namespace"],
                    # "class_count": workflow_data["ML" + str(i) + "_"],
                    "need-to-resize": workflow_data["ML" + str(i) + "_need_to_resize"],
                },
            }
            ml_messages.append(ml_message)
        return ml_messages
    return None


def prepare_cfs_message(workflow_data):
    post_pro_uuid = workflow_data["POST_PRO"]
    post_pro_out = workflow_data[post_pro_uuid + "_out"]
    cfs_message = {
        "workflow_name": workflow_data["namespace"],
        "withCfs": "true" if workflow_data.get("CF") else "false",
        # fixme: we have to also add a status indicator.
        "topic_in": post_pro_out,
        "S3_bucket": {
            "s3-bucket-name": workflow_data["s3-bucket-name"],
        },
        "els_username": base.ELASTIC_NAME,
        "els_password": base.ELASTIC_PASS,
        "elastic_host": f'http://elasticsearch.{workflow_data["namespace"]}.svc:9200',
    }
    return cfs_message


def prepare_ar_xr_message(workflow_data):
    if "AR_XR" in workflow_data and workflow_data["AR_XR"] is not None:
        ar_xr_uuid = workflow_data["AR_XR"]
        ar_xr_in = workflow_data[ar_xr_uuid + "_in"]
        ar_xr_out = workflow_data[ar_xr_uuid + "_out"]
        xr_message = {
            "s3-bucket-name": workflow_data["namespace"],
            "workflow-name": workflow_data["namespace"],
            "wfe-node-id": ar_xr_uuid,
            "input-topic": ar_xr_in,
            "output-topic": ar_xr_out,
            "workflow-status": "running",
            "crs": "EPSG:4326",
            "metadata": workflow_data["metadata"],
        }
        return xr_message
    return None


def terminate_ar_xr_message(workflow_name: str):
    return {
        "s3-bucket-name": workflow_name,
        "workflow-name": workflow_name,
        "input-topic": "",
        "output-topic": "",
        "workflow-status": base.STOPPING_STATE,
        "crs": "",
        "metadata": "",
    }


def prepare_wfe_ack(workflow_name, workflow_created, reason=None):
    import logging
    logging.info(f"Sending WFE ACK with reason: {reason}")
    if workflow_created:
        dsl_ack_msg = {
            "workflowId": workflow_name,
            "action": "create",
            "status": "success",
            "code": "200",
            "message": "Workflow successfully created.",
        }
        return dsl_ack_msg
    # the workflow was not created
    dsl_ack_msg = {
        "workflowId": workflow_name,
        "action": "create",
        "status": "failed",
        "code": "500",
        "message": reason,
    }
    logging.info(dsl_ack_msg)
    return dsl_ack_msg

def delete_wfe_ack(workflow_name):
    delete_ack_msg = {
        "workflowId": workflow_name,
        "action": "delete",
        "status": "success",
        "code": "200",
        "message": "Workflow successfully deleted.",
    }
    return delete_ack_msg


def prepare_start_pre_pro(workflow_data):
    if workflow_data is None:
        return None
    # initiate the workflow by informing the preprocessor
    pre_processor_msg = {
        "action": "initiate",
        "code": "0",
        "message": "Begin the work.",
        "inSituData": workflow_data["inSituData"],
        "inSituMeta": workflow_data["inSituMeta"],
    }
    return pre_processor_msg


def update_registry_msg(workflow_data, registry_data):
    if workflow_data is None:
        return None
    update_msg = {
        "source": base.COMPONENT_NAME,
        "action": registry_data,
        # "code": "0000",
        "message": "Workflow modification",
        "namespace": workflow_data["namespace"],
    }
    return update_msg

def workflow_notification_msg(workflow_data, notification_data):
    if workflow_data is None:
        return None
    fusion_occurrences = 0
    ml_occurrences = 0
    faas_occurrences = 0
    if "FUSION_occurrences" in workflow_data and workflow_data["FUSION_occurrences"] is not None:
        fusion_occurrences = int(workflow_data["FUSION_occurrences"])
    if "ML_occurrences" in workflow_data and workflow_data["ML_occurrences"] is not None:
        ml_occurrences = int(workflow_data["ML_occurrences"])
    if "FAAS_occurrences" in workflow_data and workflow_data["FAAS_occurrences"] is not None:
        faas_occurrences = int(workflow_data["FAAS_occurrences"])
    new_workflow_msg = {
        "component_name": base.COMPONENT_NAME,
        "status": "CREATE",
        "workflow_schema": {
            "Data Source":1,
            "Fusion": fusion_occurrences,
            "ML": ml_occurrences,
            "FaaS": faas_occurrences,
            "Data Output":1
        },
        "ordered_schema": notification_data["ordered_schema"],
        "node_mapping": notification_data["node_mapping"],
        "workflow_name": workflow_data["namespace"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return new_workflow_msg

def delete_notification_msg(workflow_data):
    new_workflow_msg = {
        "component_name": base.COMPONENT_NAME,
        "status": "DELETE",
        "workflow_schema": {
            "Pre-Processor":-1,
            "Fusion": -1,
            "ML": -1,
            "Post-Processor":-1
    },
        "workflow_name": workflow_data["namespace"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return new_workflow_msg

def fail_notification_msg(workflow_data):
    new_workflow_msg = {
        "component_name": base.COMPONENT_NAME,
        "status": "FAILED",
        "workflow_schema": {
            "Pre-Processor":-1,
            "Fusion": -1,
            "ML": -1,
            "Post-Processor":-1
    },
        "workflow_name": workflow_data["namespace"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return new_workflow_msg
