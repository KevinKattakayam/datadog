# ── Build stage ──────────────────────────────────────────────
FROM golang:1.26.12-alpine AS builder

WORKDIR /app

# Cache dependencies
COPY go.mod go.sum ./
RUN go mod download && go mod verify

# Build binary
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOMAXPROCS=2 go build -p 1 -mod=readonly -trimpath -buildvcs=false -ldflags="-s -w" -o /ingestor ./cmd/server/

# ── Runtime stage ────────────────────────────────────────────
FROM alpine:3.22

RUN apk upgrade --no-cache && apk add --no-cache ca-certificates wget

COPY --from=builder /ingestor /usr/local/bin/ingestor

EXPOSE 8080

# Same UID the Helm chart enforces (securityContext.runAsUser).
USER 65532:65532

ENTRYPOINT ["/usr/local/bin/ingestor"]
