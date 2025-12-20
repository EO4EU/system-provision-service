import base64
import json


def str_is_base64(s):
    try:
        cleaned_s = "".join(s.split())
        unpadded_length = len(cleaned_s) - cleaned_s.count("=")
        padded_s = s + "=" * ((4 - unpadded_length % 4) % 4)
        decoded_bytes = base64.b64decode(padded_s, validate=True)
        encoded_bytes = base64.b64encode(decoded_bytes)
        return encoded_bytes == s.encode()
    except Exception as e:
        return False


def check_message_format(message):
    # currently this only checks if the format is for the deletion msg
    try:
        message_dict = json.loads(message)
        if (
            "workflow_name" in message_dict
            and "operation" in message_dict
            and isinstance(message_dict["workflow_name"], str)
            and isinstance(message_dict["operation"], str)
            and message_dict["operation"] in ["stop", "delete"]
        ):
            return True
    except Exception:  # JSON parsing failed
        return False
