APP_NAME=notification-processor
CMD_PATH=./cmd/notification-processor

.PHONY: build run docker-build docker-up docker-down lint test produce-demo

build:
	go build -o bin/$(APP_NAME) $(CMD_PATH)

run:
	go run $(CMD_PATH)

docker-build:
	docker build -t $(APP_NAME) .

docker-up:
	docker-compose up --build

docker-down:
	docker-compose down -v

lint:
	golangci-lint run ./...

test:
	go test ./...

produce-demo:
	go run ./cmd/demo-producer
