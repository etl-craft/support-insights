ARG PROJECT_IMAGE
FROM ghcr.io/astral-sh/uv:0.13.17@sha256:8378047194bd6f361220fb1a9af9cebb3f348ae967f2c7d5997d47fc3dd64fe9 AS uv
FROM ${PROJECT_IMAGE}
USER root
COPY --from=uv /uv /tmp/uv
RUN /tmp/uv pip install --python /opt/etl-craft/bin/python --no-cache --compile-bytecode pymongo==4.18.3 confluent-kafka==2.12.2 && rm /tmp/uv
USER 10001
