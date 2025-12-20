import logging
import time
import urllib.parse

import requests

logger = logging.getLogger(__name__)


class OpenFaaS:
    def __init__(self, var_faas_script, requirememts, workflow, function, template):
        self.token = ""
        self.ref = "main"
        self.var_faas_script = var_faas_script
        self.var_eo4eu_workflow = workflow
        self.var_eo4eu_func = function
        self.requirememts = requirememts
        self.template = template

    def faas_app_trigger_r(self, polling=True):
        creation_url = "https://git.apps.eo4eu.eu/api/v4/projects/44/trigger/pipeline"
        payload_data = {
            "token": self.token,
            "ref": self.ref,
            "variables[FAAS_SCRIPT]": self.var_faas_script,
            "variables[FAAS_REQUIREMENTS]": self.requirememts,
            "variables[EO4EU_WORKFLOW]": self.var_eo4eu_workflow,
            "variables[EO4EU_FUNC_NAME]": self.var_eo4eu_func,
            "variables[FAAS_LANG]": self.template,
        }
        encoded_payload = urllib.parse.urlencode(payload_data)
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "Cookie": "_gitlab_session=; preferred_language=en",
        }
        response = requests.request(
            "POST", creation_url, headers=headers, data=encoded_payload
        )
        logging.info(response.text)

        if polling:
            project_id = 44
            gitlab_api_url = (
                f"https://gitlab.com/api/v4f/projects/{project_id}/pipelines"
            )
            headers = {
                "Content-Type": "application/x-www-form-urlencoded",
                "Cookie": "_gitlab_session=; preferred_language=en",
            }

            while True:
                response = requests.get(gitlab_api_url, headers=headers)

                if response.status_code == 200:
                    pipelines = response.json()
                    if pipelines:
                        latest_pipeline_status = pipelines[0]["status"]
                        logging.info(
                            f"Latest pipeline status: {latest_pipeline_status}"
                        )
                        if latest_pipeline_status == "success":
                            break
                        else:
                            # TODO: careful with this, this needs fine tuning and some more logic
                            time.sleep(2)
                    else:
                        logging.info("No pipelines found for this project.")
                        return False
                else:
                    logging.info(
                        f"Failed to fetch pipelines. Status code: {response.status_code}"
                    )
                    return False
        return True
