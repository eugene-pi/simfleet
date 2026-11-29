.PHONY: images compose-up compose-down app-up app-down compose-reset compose-restart compose-logs net-check migrate

images: ## Build docker images for all services
	@for c in $(IMAGES); do \
	  docker build -f build/Dockerfile --build-arg CMD=$$c --build-arg VERSION=$(VERSION) \
	    -t simfleet/$$c:$(VERSION) -t simfleet/$$c:latest . ; \
	done

compose-up: ## Start dependencies (postgres, kafka)
	docker compose -f ./docker/docker-compose.yml up -d

compose-down: ## Stop dependencies, keep data
	docker compose -f ./docker/docker-compose.yml down

app-up: ## Start controller and worker in compose (debug)
	docker compose -f ./docker/docker-compose.yml --profile app up -d

app-down: ## Stop controller and worker in compose (debug)
	docker compose -f ./docker/docker-compose.yml --profile app down

compose-reset: ## Stop dependencies and wipe volumes
	docker compose -f ./docker/docker-compose.yml down -v

compose-restart: ## Restart dependencies without touching the network
	docker compose -f ./docker/docker-compose.yml restart

compose-logs: ## Follow dependency logs
	docker compose logs -f ./docker/docker-compose.yml

net-check: ## Show who is connected to the shared network
	docker network inspect $(DOCKER_NETWORK) --format '{{range .Containers}}{{.Name}} {{end}}'

migrate: ## Upgrade db to the latest version
	go run ./cmd/migrate
