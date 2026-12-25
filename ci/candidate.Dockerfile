FROM ghcr.io/astral-sh/uv:0.13.17@sha256:8378047194bd6f361220fb1a9af9cebb3f348ae967f2c7d5997d47fc3dd64fe9 AS uv
FROM python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254
COPY --from=uv /uv /tmp/uv
COPY --from=candidate / /tmp/candidate/
ARG EXTRAS
RUN /tmp/uv venv /opt/etl-craft && set -- /tmp/candidate/*.whl && test "$#" -eq 1 && \
    /tmp/uv pip install --python /opt/etl-craft/bin/python --no-cache "etl-craft[${EXTRAS}] @ file://$1" && \
    python -m pip uninstall --yes setuptools wheel pip && \
    rm -rf /usr/local/lib/python3.11/ensurepip/_bundled && \
    rm -rf /tmp/uv /tmp/candidate && groupadd --gid 10001 craft && \
    useradd --uid 10001 --gid craft --home-dir /state craft && \
    install -d -o 10001 -g 10001 /project /state
ENV PATH="/opt/etl-craft/bin:$PATH" HOME=/state PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /project
COPY --chown=10001:10001 project/ /project/
USER 10001:10001
ENTRYPOINT ["etl-craft"]
