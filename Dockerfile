# syntax=docker/dockerfile:1

FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/raftkv ./cmd/raftkv \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/raftctl ./cmd/raftctl

FROM alpine:3.20
RUN adduser -D -H -u 10001 raft \
    && mkdir -p /data \
    && chown raft:raft /data
COPY --from=build /out/raftkv /usr/local/bin/raftkv
COPY --from=build /out/raftctl /usr/local/bin/raftctl
USER raft
WORKDIR /data
EXPOSE 8081
HEALTHCHECK --interval=5s --timeout=2s --start-period=3s --retries=10 \
    CMD wget -q -O - http://127.0.0.1:8081/healthz >/dev/null || exit 1
ENTRYPOINT ["/usr/local/bin/raftkv"]
