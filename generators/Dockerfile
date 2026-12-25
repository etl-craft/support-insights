FROM python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254
WORKDIR /app
COPY generators/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    python -m pip uninstall --yes setuptools wheel pip && \
    rm -rf /usr/local/lib/python3.11/ensurepip/_bundled
COPY generators/ generators/
COPY infra/entrypoint/ infra/entrypoint/
COPY project/seeds/ project/seeds/
ENV PYTHONPATH=/app/generators PYTHONUNBUFFERED=1
RUN mkdir -p /app/storage /app/logs && useradd -u 10001 generator && chown -R generator /app
USER 10001
CMD ["sh", "-c", "python generators/initialize.py && exec python infra/entrypoint/data_generator_orchestrator.py"]
