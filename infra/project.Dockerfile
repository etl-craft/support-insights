ARG BASE_IMAGE
FROM ghcr.io/astral-sh/uv:0.13.17@sha256:8378047194bd6f361220fb1a9af9cebb3f348ae967f2c7d5997d47fc3dd64fe9 AS uv

FROM ${BASE_IMAGE}
ARG VERSION
ARG EXTRAS
USER root
COPY --from=uv /uv /tmp/uv
RUN if [ ! -x /opt/etl-craft/bin/python ]; then \
      /tmp/uv venv /opt/etl-craft && \
      groupadd --gid 10001 craft && useradd --uid 10001 --gid craft --home-dir /state craft && \
      python -m pip uninstall --yes setuptools wheel pip && \
      rm -rf /usr/local/lib/python3.11/ensurepip/_bundled; \
    fi && \
    /tmp/uv pip install --python /opt/etl-craft/bin/python --no-cache --compile-bytecode \
      --default-index https://pypi.org/simple "etl-craft[${EXTRAS}]==${VERSION}" && \
    install -d -o 10001 -g 10001 /project /state && rm /tmp/uv
ENV PATH="/opt/etl-craft/bin:$PATH" HOME=/state PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /project
COPY --chown=10001:10001 project/ /project/
USER 10001:10001
ENTRYPOINT ["etl-craft"]
