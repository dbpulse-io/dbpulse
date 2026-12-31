# Build from staged static binaries at bin/<architecture>/dbpulse.
FROM docker.io/library/alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2 AS certificates

FROM scratch
ARG TARGETARCH

COPY --from=certificates /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --chmod=0555 bin/${TARGETARCH}/dbpulse /usr/local/bin/dbpulse

# Expose default metrics port
EXPOSE 9300

# Run as non-root user (nobody:nogroup)
USER 65534:65534

ENTRYPOINT ["/usr/local/bin/dbpulse"]
CMD ["--help"]
