FROM scratch
ARG TARGETARCH
COPY LICENSE /LICENSE
COPY --chmod=0755 quiesce-linux-${TARGETARCH} /quiesce
ENTRYPOINT ["/quiesce"]
