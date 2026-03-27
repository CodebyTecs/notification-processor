FROM golang:1.25.5 AS builder

WORKDIR /app

COPY go.mod .
COPY go.sum .
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o notification-processor ./cmd/notification-processor

FROM alpine:3.18

WORKDIR /app

COPY --from=builder /app/notification-processor /app/notification-processor

CMD ["/app/notification-processor"]