import requests


class FaaS_CICD:
    def __init__(self):
        self.api_url = "https://gitpcomp.di.uoa.gr/api/v4"
        self.access_token = ""
        self.headers = {"PRIVATE-TOKEN": self.access_token}
        self.project_id = "YOUR_PROJECT_ID"
        self.image_name = "your-image-name"
        self.image_tag = "your-image-tag"
        self.project_name = "project name here"


def create_cicd_project(self):
    namespace_id = "1"  # Replace with your namespace ID or name
    data = {
        "name": self.project_name,
        "namespace_id": namespace_id,
    }
    response = requests.post(
        f"{self.api_url}/projects", headers=self.headers, json=data
    )
    if response.status_code == 201:
        print(f"Project {self.project_name} created successfully.")
        return True
    else:
        print(f"Error creating project: {response.status_code} - {response.text}")
        return False


def get_docker_img(self):
    registry_url = f"{self.api_url}/projects/{self.project_id}/registry/repositories"
    response = requests.get(registry_url, headers=self.headers)

    if response.status_code == 200:
        registry_data = response.json()
        for image in registry_data:
            if image["name"] == self.image_name:
                image_url = image["location"]
                image_url_with_tag = f"{image_url}:{self.image_tag}"
                print(f"Docker image URL: {image_url_with_tag}")
                return image_url_with_tag
        else:
            print("Image not found in the registry.")
    else:
        print(
            f"Error listing registry images: {response.status_code} - {response.text}"
        )
    return None
