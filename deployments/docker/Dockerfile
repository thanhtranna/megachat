# === Go services multi-stage build ===
# Produces minimal scratch-based images (~15MB)
# Build: docker build --build-arg SERVICE=gateway -f deployments/docker/Dockerfile -t megachat-gateway .

ARG SERVICE=gateway

# Stage 1: Build
FROM golang:1.25-alpine AS builder

ARG SERVICE
# TARGETARCH is provided automatically by BuildKit from --platform (or the build
# host arch). Defaulting to amd64 keeps CI (amd64 runners) byte-for-byte identical
# while letting local Apple-silicon builds produce native arm64 images.
ARG TARGETARCH
ENV CGO_ENABLED=0 GOOS=linux

WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN GOARCH=${TARGETARCH:-amd64} go build -ldflags="-s -w" -o /app ./cmd/${SERVICE}

# Stage 2: Runtime
FROM scratch

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /app /app

EXPOSE 8080 9090 9091

ENTRYPOINT ["/app"]
