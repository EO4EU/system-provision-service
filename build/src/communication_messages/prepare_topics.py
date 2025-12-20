def create_topic_req(topic_name):
    topic_req = {"topic_name": topic_name, "operation": "create"}
    return topic_req


def delete_topic_req(topic_name):
    topic_req = {"topic_name": topic_name, "operation": "delete"}
    return topic_req


def create_s3_bucket_rq(bucket_name):
    topic_req = {"bucket_name": bucket_name, "operation": "recreate"}
    return topic_req


def delete_s3_bucket_rq(bucket_name):
    topic_req = {"bucket_name": bucket_name, "operation": "delete"}
    return topic_req
