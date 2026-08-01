# External base references stay digest-pinned so Pymes releases are
# reproducible even when the human-readable Docker Hub tags move.
FROM golang:1.26.5-alpine@sha256:0178a641fbb4858c5f1b48e34bdaabe0350a330a1b1149aabd498d0699ff5fb2 AS go-base

WORKDIR /app

# Install build dependencies
RUN apk add --no-cache git ca-certificates tzdata

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

FROM go-base AS pymes-accounting-builder
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /pymes-accounting ./cmd/pymes-accounting

FROM go-base AS migrate-builder
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /migrate ./cmd/migrate

FROM go-base AS pymes-accounting-admin-builder
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /pymes-accounting-admin ./cmd/pymes-accounting-admin

FROM go-base AS builder

# Generate swagger docs
RUN go install github.com/swaggo/swag/cmd/swag@latest && \
    swag init -g cmd/api/main.go -o docs --parseDependency --parseInternal

# Build the API server
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /api ./cmd/api

# Build the migration tool
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /migrate ./cmd/migrate

# Final stage
FROM alpine:3.19@sha256:6baf43584bcb78f2e5847d1de515f23499913ac9f12bdf834811a3145eb11ca1

WORKDIR /app

# Install runtime dependencies
RUN apk add --no-cache ca-certificates tzdata

# Copy binaries from builder
COPY --from=builder /api /app/api
COPY --from=pymes-accounting-builder /pymes-accounting /app/pymes-accounting
COPY --from=migrate-builder /migrate /app/migrate
COPY --from=builder /app/migrations /app/migrations

# Create non-root user
RUN addgroup -g 1000 -S appgroup && \
    adduser -u 1000 -S appuser -G appgroup && \
    chown -R appuser:appgroup /app

USER appuser

EXPOSE 8080

CMD ["/app/api"]

FROM alpine:3.19@sha256:6baf43584bcb78f2e5847d1de515f23499913ac9f12bdf834811a3145eb11ca1 AS pymes-accounting
WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata && addgroup -g 1000 -S appgroup && adduser -u 1000 -S appuser -G appgroup
COPY --from=pymes-accounting-builder /pymes-accounting /app/pymes-accounting
USER appuser
EXPOSE 8080
CMD ["/app/pymes-accounting"]

FROM alpine:3.19@sha256:6baf43584bcb78f2e5847d1de515f23499913ac9f12bdf834811a3145eb11ca1 AS pymes-accounting-migrate
WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata && addgroup -g 1000 -S appgroup && adduser -u 1000 -S appuser -G appgroup
COPY --from=migrate-builder /migrate /app/migrate
COPY --from=go-base /app/migrations/pymes-accounting /app/migrations
RUN chown -R appuser:appgroup /app
USER appuser
CMD ["/app/migrate", "-direction", "up", "-path", "/app/migrations", "-table", "pymes_headless_schema_migrations"]

FROM alpine:3.19@sha256:6baf43584bcb78f2e5847d1de515f23499913ac9f12bdf834811a3145eb11ca1 AS pymes-accounting-admin
WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata && addgroup -g 1000 -S appgroup && adduser -u 1000 -S appuser -G appgroup
COPY --from=pymes-accounting-admin-builder /pymes-accounting-admin /app/pymes-accounting-admin
COPY --from=go-base /app/migrations/pymes-accounting /app/migrations
RUN chown -R appuser:appgroup /app
USER appuser
ENV ACCOUNTING_ADMIN_OPERATION=serve
EXPOSE 8080
CMD ["/app/pymes-accounting-admin"]
