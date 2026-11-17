# syntax=docker/dockerfile:1
ARG BUILDER_IMAGE=docker.io/golang:1.26
ARG FINAL_IMAGE=docker.io/redhat/ubi9:9.4
ARG http_proxy
ARG https_proxy
ARG no_proxy

FROM $BUILDER_IMAGE AS builder

ENV LANG=en_US.utf8
ENV LC_ALL=en_US.utf8

ARG TARGETARCH
ARG TARGETOS

ENV GOOS=$TARGETOS
ENV GOARCH=$TARGETARCH
ENV CGO_ENABLED=0

COPY . .

RUN echo "myuser:x:1001:" > /group
RUN echo "myuser:x:1001:1001::/:/xdcrDiffer" > /passwd

# github.com/couchbase/goxdcr is a private repo and is not on proxy.golang.org,
# so fetch it directly over SSH using the host's forwarded ssh-agent:
#   docker build --ssh default -t xdcr-differ .
ENV GOPRIVATE=github.com/couchbase/goxdcr
RUN git config --global url."ssh://git@github.com/couchbase/goxdcr".insteadOf "https://github.com/couchbase/goxdcr" && \
    mkdir -p -m 0700 /root/.ssh && ssh-keyscan -t ed25519 github.com >> /root/.ssh/known_hosts

RUN --mount=type=ssh go build -ldflags='-s -w -extldflags "-static"' -v \
    -o xdcrDiffer main.go

RUN chmod +x ./runDiffer.sh

FROM $FINAL_IMAGE AS final

COPY --from=builder /go/xdcrDiffer /
COPY --from=builder /go/runDiffer.sh /
COPY --from=builder /group /etc/group
COPY --from=builder /passwd /etc/passwd

USER 1001
ENTRYPOINT ["/runDiffer.sh"]
