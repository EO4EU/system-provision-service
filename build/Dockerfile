# syntax=docker/dockerfile:1

FROM python:3.11-alpine3.19

WORKDIR /app

RUN apk add --no-cache build-base librdkafka-dev

RUN addgroup -g 1000 eo4eu && \
    adduser -D -u 1000 -G eo4eu eo4eu

COPY requirements.txt requirements.txt

RUN pip install --upgrade pip
RUN pip install -r requirements.txt
# RUN apt-get install openssl
# RUN apt-get install ca-certificates

COPY src src
COPY tests tests
# COPY __init__.py __init__.py 

RUN chown -R eo4eu:eo4eu /app

USER eo4eu

CMD [ "python", "-m", "src.app"]
# CMD [ "pytest",  "test.test_argocd"]
# CMD ["python3", "-m" , "flask", "run", "--host=0.0.0.0"]