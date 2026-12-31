# syntax=docker/dockerfile:1

FROM golang:1.27.5-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

ARG VERSION=1.0.0

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/worker ./cmd/worker

# Pre-warm an immutable Go stdlib GOCACHE (CGO_ENABLED=0, GOPROXY=off) so
# sandboxed learner jobs do not recompile stdlib packages on every execution.
RUN mkdir -p /tmp/warm /opt/stack-atlas/go-stdlib-cache && \
    printf 'module stackatlas.local/warmup\n\ngo 1.27.5\n' > /tmp/warm/go.mod && \
    printf 'package warmup\nimport (\n\t_ "bufio"\n\t_ "bytes"\n\t_ "context"\n\t_ "encoding/json"\n\t_ "errors"\n\t_ "fmt"\n\t_ "io"\n\t_ "math"\n\t_ "net"\n\t_ "os"\n\t_ "os/exec"\n\t_ "reflect"\n\t_ "regexp"\n\t_ "slices"\n\t_ "sort"\n\t_ "strconv"\n\t_ "strings"\n\t_ "sync"\n\t"testing"\n\t_ "time"\n\t_ "unicode/utf8"\n)\nfunc TestWarmup(t *testing.T) {}\n' > /tmp/warm/warmup_test.go && \
    cd /tmp/warm && \
    CGO_ENABLED=0 GOPROXY=off GOSUMDB=off GOCACHE=/opt/stack-atlas/go-stdlib-cache GOTMPDIR=/tmp/warm \
    go test -c -o /tmp/warm/warmup.test . && \
    rm -rf /tmp/warm

FROM golang:1.27.5-alpine AS runtime

RUN apk add --no-cache tini python3 nodejs sqlite && \
    addgroup -g 10001 -S engine && \
    adduser -u 10001 -S -G engine -H -s /sbin/nologin engine && \
    mkdir -p /tmp/stack-atlas-sandbox /opt/stack-atlas/go-stdlib-cache && \
    chown -R engine:engine /tmp/stack-atlas-sandbox

COPY --from=builder /out/worker /usr/local/bin/worker
COPY --from=builder /opt/stack-atlas/go-stdlib-cache /opt/stack-atlas/go-stdlib-cache

RUN chmod 0755 /usr/local/bin/worker && \
    chmod -R a+rX,a-w /opt/stack-atlas/go-stdlib-cache

ENV ENGINE_METRICS_ADDR=:18081 \
    ENGINE_SHUTDOWN_TIMEOUT=35s \
    ENGINE_MAX_CONCURRENT_JOBS=4 \
    ENGINE_SANDBOX_STDLIB_CACHE_DIR=/opt/stack-atlas/go-stdlib-cache \
    TMPDIR=/tmp/stack-atlas-sandbox

EXPOSE 18081

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -q -O /dev/null http://127.0.0.1:18081/readyz || exit 1

USER 10001:10001

ENTRYPOINT ["/sbin/tini", "--", "/usr/local/bin/worker"]
