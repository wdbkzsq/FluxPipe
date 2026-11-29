.PHONY: up down logs build

up:
	sudo docker compose up --build -d

down:
	sudo docker compose down

logs:
	sudo docker compose logs -f

build:
	go build ./cmd/...
