ARG BASE_IMAGE
FROM ghcr.io/astral-sh/uv:0.12.17@sha256:10787c682e4184e4f290de1171fd4703dc63de99221f10fe1c99002ce7fa9acc AS uv

FROM ${BASE_IMAGE}
ARG VERSION
ARG EXTRAS
USER root
COPY --from=uv /uv /tmp/uv
RUN if [ ! -x /opt/etl-craft/bin/python ]; then \
      /tmp/uv venv /opt/etl-craft && \
      groupadd --gid 10001 craft && useradd --uid 10001 --gid craft --home-dir /state craft; \
    fi && \
    /tmp/uv pip install --python /opt/etl-craft/bin/python --no-cache --compile-bytecode \
      --default-index https://pypi.org/simple "etl-craft[${EXTRAS}]==${VERSION}" && \
    install -d -o 10001 -g 10001 /project /state && rm /tmp/uv
ENV PATH="/opt/etl-craft/bin:$PATH" HOME=/state PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /project
COPY --chown=10001:10001 project/ /project/
USER 10001:10001
ENTRYPOINT ["etl-craft"]
