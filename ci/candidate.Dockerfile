FROM ghcr.io/astral-sh/uv:0.12.17@sha256:10787c682e4184e4f290de1171fd4703dc63de99221f10fe1c99002ce7fa9acc AS uv
FROM python:3.11-slim-bookworm@sha256:94a8fee35252d06ab75856f15f12c7bae67b10e8a6da93c7fded82b2610926cd
COPY --from=uv /uv /tmp/uv
COPY --from=candidate / /tmp/candidate/
ARG EXTRAS
RUN /tmp/uv venv /opt/etl-craft && set -- /tmp/candidate/*.whl && test "$#" -eq 1 && \
    /tmp/uv pip install --python /opt/etl-craft/bin/python --no-cache "etl-craft[${EXTRAS}] @ file://$1" && \
    rm -rf /tmp/uv /tmp/candidate && groupadd --gid 10001 craft && \
    useradd --uid 10001 --gid craft --home-dir /state craft && \
    install -d -o 10001 -g 10001 /project /state
ENV PATH="/opt/etl-craft/bin:$PATH" HOME=/state PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /project
COPY --chown=10001:10001 project/ /project/
USER 10001:10001
ENTRYPOINT ["etl-craft"]
