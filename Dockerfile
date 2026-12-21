# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/scriptcat-value-sync ./cmd/scriptcat-value-sync \
    && mkdir -p /out/data \
    && chown 65532:65532 /out/data

FROM scratch
WORKDIR /app
COPY --from=build /out/scriptcat-value-sync /app/scriptcat-value-sync
COPY --from=build --chown=65532:65532 /out/data /data
ENV ADDR=:8080
ENV DB_PATH=/data/value-sync.db
VOLUME ["/data"]
EXPOSE 8080
USER 65532:65532
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 CMD ["/app/scriptcat-value-sync", "healthcheck"]
ENTRYPOINT ["/app/scriptcat-value-sync"]
