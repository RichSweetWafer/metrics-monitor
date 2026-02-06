# --- Build stage ---
FROM golang:1.26-alpine AS base
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY ./modules .

# --- Consumer build ---
FROM base AS consumer-builder
RUN cd ./consumer && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/bin/consumer consumer.go
# --- Producer build ---
FROM base AS producer-builder
RUN cd ./producer && \
CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/bin/producer producer.go
    

# --- Consumer Runtime ---
FROM alpine:3.21 AS consumer
WORKDIR /
COPY --from=consumer-builder /app/bin/consumer /consumer
CMD ["/consumer"]
    
# --- Producer Runtime ---
FROM alpine:3.21 AS producer
WORKDIR /
COPY --from=producer-builder /app/bin/producer /producer
CMD ["/producer"]

