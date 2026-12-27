ARG POSTGRES_BASE=docker.io/library/postgres:16.16-alpine3.24@sha256:a57ffd0e539298e6b2e911f39ca6346960ab643ab641953477396810638ff8bb
FROM python:3.12.16-slim@sha256:4a68d3169325c47e1bafbb86425220f03fbdff6f079a419e8d39407183288217 AS gosu-build
ARG TARGETARCH
ADD --checksum=sha256:174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91 https://go.dev/dl/go1.27.5.linux-amd64.tar.gz /tmp/go.tar.gz
ADD --checksum=sha256:2b70da8a5480fafedc16bb1fc91b572f064d03df736cbd91a616af2f1b66ab51 https://codeload.github.com/tianon/gosu/tar.gz/29b939aa5bd4dc588af765b8248f6e39150d2565 /tmp/gosu.tar.gz
ENV GOTOOLCHAIN=local GOENV=off GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1 \
    GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
RUN test "$TARGETARCH" = amd64 \
    && mkdir -p /tmp/gosu-src /out \
    && tar -xf /tmp/go.tar.gz -C /tmp \
    && tar -xf /tmp/gosu.tar.gz --strip-components=1 -C /tmp/gosu-src
WORKDIR /tmp/gosu-src
RUN test "$(/tmp/go/bin/go version)" = "go version go1.27.5 linux/amd64" \
    && /tmp/go/bin/go mod download \
    && /tmp/go/bin/go mod verify
RUN --network=none GOPROXY=off /tmp/go/bin/go test -mod=readonly ./... \
    && GOPROXY=off /tmp/go/bin/go build -mod=readonly -trimpath -buildvcs=false -ldflags "-d -w" -o /out/gosu . \
    && echo "2ebdcc5c0592cad8a66833d64aa49aa91c80fef1d4c66e0ece7b73a4a216a64d  /out/gosu" | sha256sum -c -

FROM ${POSTGRES_BASE}
RUN apk add --no-cache busybox=1.37.0-r35 busybox-binsh=1.37.0-r35 ssl_client=1.37.0-r35
COPY --from=gosu-build --chown=0:0 --chmod=0755 /out/gosu /usr/local/bin/gosu
