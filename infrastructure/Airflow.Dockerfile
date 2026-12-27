FROM apache/airflow:slim-3.4.1-python3.12@sha256:2ca7b6b3fad9e0750e14dbc916a3b1678a9b28fb177e0b76c042050a51e2d0e6
RUN mkdir -p /opt/airflow/project /opt/airflow/state /opt/airflow/logs
WORKDIR /opt/airflow/project
COPY --chown=airflow:root requirements-airflow-linux-amd64.lock ./
RUN --mount=type=bind,source=infrastructure/airflow-wheels,target=/wheels,readonly \
    set -eu; \
    if find /wheels -name '*.whl' | grep -q .; then \
        export PIP_NO_INDEX=1 PIP_FIND_LINKS=/wheels; \
    fi; \
    python -m pip install --no-cache-dir --timeout 45 --retries 5 \
        --only-binary=:all: --require-hashes --no-deps -r requirements-airflow-linux-amd64.lock
COPY --chown=airflow:root pyproject.toml LICENSE ./
COPY --chown=airflow:root src ./src
RUN --network=none python -m pip install --no-cache-dir --no-build-isolation --no-deps --no-index . && \
    python -m pip check
COPY --chown=airflow:root airflow/dags /opt/airflow/dags
COPY --chown=airflow:root tests ./tests
COPY --chown=airflow:root analytics/metrics.v1.yaml ./analytics/metrics.v1.yaml
COPY --chown=airflow:root infrastructure/airflow_live_probe.py ./airflow_live_probe.py

# The runtime uses local DAGs and PostgreSQL. These inherited clients,
# XML libraries and development headers are not required after wheel installation.
USER root
RUN --network=none set -eu; \
    set -- libc6-dev libexpat1-dev libpython-3.12-dev libxml2 libxmlsec1t64 \
        libxmlsec1t64-openssl libxslt1.1 linux-libc-dev openssh-client python-3.12-dev zlib1g-dev; \
    plan="$(apt-get -s purge "$@")"; \
    expected="$(printf '%s\n' "$@" | LC_ALL=C sort)"; \
    removals="$(printf '%s\n' "$plan" | sed -n 's/^Purg \([^ ]*\).*/\1/p' | LC_ALL=C sort)"; \
    test "$removals" = "$expected"; \
    if printf '%s\n' "$plan" | grep -q '^Inst '; then exit 1; fi; \
    apt-get -y --no-download --allow-change-held-packages purge "$@"; \
    for package in "$@"; do \
        if dpkg-query -s "$package" >/dev/null 2>&1; then exit 1; fi; \
    done; \
    ! command -v ssh
# Keep the Debian account-management utilities and install the fixed versions.
RUN set -eu; \
    apt-get update; \
    set -- login.defs=1:4.17.5-0+deb13u1 passwd=1:4.17.5-0+deb13u1; \
    plan="$(apt-get -s --no-install-recommends --no-remove --only-upgrade install "$@")"; \
    changes="$(printf '%s\n' "$plan" | sed -n 's/^Inst \([^ ]*\).*/\1/p' | LC_ALL=C sort)"; \
    test "$changes" = "$(printf '%s\n' login.defs passwd)"; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends --no-remove --only-upgrade "$@"; \
    for package in "$@"; do \
        test "$(dpkg-query -W -f='${Version}' "${package%%=*}")" = "${package#*=}"; \
    done; \
    apt-get clean; \
    rm -rf /var/lib/apt/lists/*

# The supported DAGs use local bundles, HTTP and the SQLite Python module.
RUN --network=none set -eu; \
    set -- git sqlite3 wget; \
    plan="$(apt-get -s purge "$@")"; \
    removals="$(printf '%s\n' "$plan" | sed -n 's/^Purg \([^ ]*\).*/\1/p' | LC_ALL=C sort)"; \
    test "$removals" = "$(printf '%s\n' "$@")"; \
    if printf '%s\n' "$plan" | grep -q '^Inst '; then exit 1; fi; \
    apt-get -y --no-download purge "$@"; \
    for command in "$@"; do \
        if command -v "$command" >/dev/null 2>&1; then exit 1; fi; \
    done

# Accept signed Debian Trixie revisions at or above the verified security floor.
# The live mirror replaces previous revisions when new fixes are published.
RUN set -eu; \
    export LC_ALL=C; \
    set -- -o Dir::Etc::sourcelist=/etc/apt/sources.list.d/debian.sources -o Dir::Etc::sourceparts=-; \
    apt-get "$@" -o APT::Update::Error-Mode=any update; \
    version="$(apt-cache "$@" policy sudo | awk '$1 == "Candidate:" {print $2}')"; \
    test -n "$version" && test "$version" != '(none)'; \
    dpkg --compare-versions "$version" ge '1.9.16p2-3+deb13u9'; \
    plan="$(apt-get "$@" -s --no-install-recommends --no-remove --only-upgrade install "sudo=$version")"; \
    changes="$(printf '%s\n' "$plan" | sed -n 's/^Inst \([^ ]*\).*/\1/p')"; \
    case "$changes" in \
        sudo) DEBIAN_FRONTEND=noninteractive apt-get "$@" install -y --no-install-recommends --no-remove --only-upgrade "sudo=$version" ;; \
        '') test "$(dpkg-query -W -f='${Version}' sudo)" = "$version" ;; \
        *) printf 'Unexpected package changes while upgrading sudo: %s\n' "$changes" >&2; exit 1 ;; \
    esac; \
    installed="$(dpkg-query -W -f='${Version}' sudo)"; \
    test "$installed" = "$version"; \
    printf 'Debian sudo version: %s\n' "$installed"; \
    apt-get clean; \
    rm -rf /var/lib/apt/lists/*
USER airflow
