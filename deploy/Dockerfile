# Build: docker build -f deploy/Dockerfile -t rail .
FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/raild ./cmd/raild \
 && CGO_ENABLED=0 go build -trimpath -o /out/rail ./cmd/rail \
 && mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/raild /out/rail /usr/local/bin/
# The image runs as the distroless "nonroot" user (65532), which must own
# the data directory.
COPY --from=build --chown=65532:65532 /out/data /data
VOLUME /data
# Inside the container raild listens on all interfaces so Docker can forward
# to it; docker-compose publishes the ports on 127.0.0.1 only. Never publish
# them on a public interface: Rail has no auth or TLS.
EXPOSE 7070 9100
ENTRYPOINT ["raild", "-data", "/data", "-addr", "0.0.0.0:7070", "-metrics-addr", "0.0.0.0:9100"]
