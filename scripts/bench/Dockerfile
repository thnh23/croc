# Image for the QUIC/TCP benchmark. bench.py cross-compiles the binaries into
# .build/ before building this image; see src/docs/TESTING.md.
FROM alpine:3
RUN apk add --no-cache iproute2 ca-certificates
COPY .build/croc .build/netimpair .build/benchtool router.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/croc /usr/local/bin/netimpair /usr/local/bin/benchtool /usr/local/bin/router.sh
ENV CROC_NO_UPDATE_CHECK=1 CROC_DO_CHECK=0
WORKDIR /root
