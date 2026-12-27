ARG ANALYTICS_PYTHON_BASE=python:3.14.11-slim-trixie@sha256:03d49e06b761277805c529646a538515c22d7b1e2240fc62b704b0e027a2ae2e
FROM ${ANALYTICS_PYTHON_BASE} AS with-pip
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    VIRTUAL_ENV=/opt/bci-analytics
WORKDIR /workspace
COPY requirements-analytics-linux-amd64.lock ./
COPY infrastructure/mlflow/bootstrap-linux-amd64.lock /opt/locks/pip-linux-amd64.lock
RUN python -m venv "$VIRTUAL_ENV" \
    && "$VIRTUAL_ENV/bin/python" -m pip install --no-cache-dir --require-hashes -r /opt/locks/pip-linux-amd64.lock \
    && "$VIRTUAL_ENV/bin/python" -m pip install --no-cache-dir --timeout 60 --retries 5 --require-hashes -r requirements-analytics-linux-amd64.lock \
    && "$VIRTUAL_ENV/bin/python" -m pip check
COPY src ./src
COPY analytics/dbt ./analytics/dbt
COPY analytics/metrics.v1.yaml ./analytics/metrics.v1.yaml
COPY tests/unit/test_analytics.py ./tests/unit/test_analytics.py
FROM with-pip AS clean
RUN "$VIRTUAL_ENV/bin/python" -m pip uninstall --yes pip \
    && /usr/local/bin/python -m pip uninstall --yes pip \
    && rm -rf /usr/local/lib/python3.14/ensurepip/_bundled

FROM scratch
COPY --from=clean / /
ENV PATH=/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin LANG=C.UTF-8 \
    PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false VIRTUAL_ENV=/opt/bci-analytics
WORKDIR /workspace
ENTRYPOINT ["/opt/bci-analytics/bin/python", "-m", "src.analytics.build"]
