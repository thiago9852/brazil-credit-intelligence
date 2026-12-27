FROM bci_analytics_base AS analytics
# Populate the prefix expected by the Airflow task subprocess. A venv alone
# can point to the builder's Python, which is absent in the Airflow base.
RUN set -eu; \
    runtime=/opt/bci-analytics; \
    "$runtime/bin/python" -m pip check; \
    "$runtime/bin/python" -m pip uninstall --yes pip; \
    install -m 0755 /usr/local/bin/python3.14 "$runtime/bin/python-runtime"; \
    ln -sfn python-runtime "$runtime/bin/python"; \
    ln -sfn python-runtime "$runtime/bin/python3"; \
    ln -sfn python-runtime "$runtime/bin/python3.14"; \
    cp -a /usr/local/lib/libpython3*.so* "$runtime/lib/"; \
    sed -i 's|^home = .*|home = /opt/bci-analytics/bin|' "$runtime/pyvenv.cfg"; \
    archive=$(mktemp); \
    tar -C /usr/local/lib/python3.14 --exclude='./site-packages' --exclude='./ensurepip' -cf "$archive" .; \
    tar -C "$runtime/lib/python3.14" -xf "$archive"; \
    rm "$archive"

FROM bci_airflow_base
COPY --from=analytics /opt/bci-analytics /opt/bci-analytics
COPY --chown=airflow:root src ./src
COPY --chown=airflow:root analytics ./analytics
COPY --chown=airflow:root requirements-analytics.lock ./
COPY --chown=airflow:root airflow/public_dags /opt/airflow/public_dags
COPY --chown=airflow:root infrastructure/public/airflow-start.sh /opt/airflow/public-start.sh
ENV BCI_ANALYTICS_PYTHON=/opt/bci-analytics/bin/python3.14
COPY --chown=airflow:root tests ./tests
