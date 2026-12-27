FROM python:3.12.16-slim@sha256:4a68d3169325c47e1bafbb86425220f03fbdff6f079a419e8d39407183288217 AS with-pip
ENV VIRTUAL_ENV=/opt/tracking
ENV PATH="/opt/tracking/bin:$PATH"
COPY bootstrap-linux-amd64.lock tracking-linux-amd64.lock /opt/locks/
RUN python -m venv "$VIRTUAL_ENV" \
    && python -m pip install --no-cache-dir --index-url https://pypi.org/simple --only-binary=:all: --require-hashes -r /opt/locks/bootstrap-linux-amd64.lock \
    && python -m pip install --no-cache-dir --index-url https://pypi.org/simple --only-binary=:all: --require-hashes -r /opt/locks/tracking-linux-amd64.lock \
    && python -m pip check \
    && mkdir /artifacts && chown 10001:10001 /artifacts
RUN /usr/local/bin/python -m pip uninstall --yes pip \
    && rm -rf /usr/local/lib/python3.12/ensurepip/_bundled \
    && /opt/tracking/bin/python -m pip check

FROM with-pip AS build
RUN /opt/tracking/bin/python -m pip uninstall --yes pip

FROM scratch
COPY --from=build / /
ENV VIRTUAL_ENV=/opt/tracking
ENV PATH="/opt/tracking/bin:/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin"
COPY --chmod=0444 launch.py /launch.py
# DSA-6714-1 applies to login.defs and passwd from the Debian shadow source.
RUN set -eu; \
    export LC_ALL=C; \
    apt-get -o APT::Update::Error-Mode=any update; \
    shadow_floor='1:4.17.5-0+deb13u1'; \
    login_version="$(apt-cache policy login.defs | awk '$1 == "Candidate:" {print $2}')"; \
    passwd_version="$(apt-cache policy passwd | awk '$1 == "Candidate:" {print $2}')"; \
    dpkg --compare-versions "$login_version" ge "$shadow_floor"; \
    dpkg --compare-versions "$passwd_version" ge "$shadow_floor"; \
    set -- libc-bin=2.41-12+deb13u6 libc6=2.41-12+deb13u6 \
        openssl=3.5.10-1~deb13u1 libssl3t64=3.5.10-1~deb13u1 openssl-provider-legacy=3.5.10-1~deb13u1 \
        libzstd1=1.5.7+dfsg-1+deb13u1 "login.defs=$login_version" "passwd=$passwd_version"; \
    plan="$(apt-get -s --no-install-recommends --no-remove --only-upgrade install "$@")"; \
    for package in $(printf '%s\n' "$plan" | sed -n 's/^Inst \([^ ]*\).*/\1/p'); do \
        case "$package" in \
            libc-bin|libc6|openssl|libssl3t64|openssl-provider-legacy|libzstd1|login.defs|passwd) ;; \
            *) printf 'Unexpected package change: %s\n' "$package" >&2; exit 1 ;; \
        esac; \
    done; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends --no-remove --only-upgrade "$@"; \
    test "$(dpkg-query -W -f='${Version}' login.defs)" = "$login_version"; \
    test "$(dpkg-query -W -f='${Version}' passwd)" = "$passwd_version"; \
    printf 'Debian shadow binaries: login.defs=%s passwd=%s\n' "$login_version" "$passwd_version"; \
    apt-get clean; \
    rm -rf /var/lib/apt/lists/*
USER 10001:10001
ENTRYPOINT ["python", "/launch.py"]
