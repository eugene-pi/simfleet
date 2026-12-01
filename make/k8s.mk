.PHONY: cluster-up cluster-reset k8s-load k8s-migrate k8s-secrets k8s-deploy grafana prometheus

cluster-up: ## Create the k3d cluster
	@docker network inspect $(DOCKER_NETWORK) >/dev/null 2>&1 || \
	  { echo "network $(DOCKER_NETWORK) not found — run 'make compose-up' first"; exit 1; }
	k3d cluster create simfleet --agents 2 \
	  --k3s-arg "--disable=traefik@server:0" --network $(DOCKER_NETWORK)

cluster-reset: ## Recreate the cluster from scratch and deploy everything
	-k3d cluster delete simfleet
	$(MAKE) cluster-up
	$(MAKE) k8s-load
	helm install keda kedacore/keda -n keda --create-namespace --wait
	$(MAKE) k8s-deploy

k8s-load: images ## Import images into the cluster
	k3d image import -c simfleet $(addprefix simfleet/,$(addsuffix :$(VERSION),$(IMAGES)))

k8s-migrate: ## Apply migrations one more time
	kubectl delete job simfleet-migrate
	kubectl apply -f deploy/k8s/10-migrate.yaml

k8s-secrets: ## Create secrets from the environment
	kubectl create secret generic simfleet-secrets \
	  --from-literal=DATABASE_URL="$(K8S_DATABASE_URL)" \
	  --dry-run=client -o yaml | kubectl apply -f -

k8s-deploy: ## Apply all manifests, waiting for the migration
	kubectl apply -f deploy/k8s/00-configmap.yaml
	$(MAKE) k8s-secrets
	-kubectl delete job simfleet-migrate --ignore-not-found
	kubectl apply -f deploy/k8s/10-migrate.yaml
	kubectl wait --for=condition=complete job/simfleet-migrate --timeout=60s
	kubectl apply -f deploy/k8s/20-controller.yaml
	kubectl apply -f deploy/k8s/30-worker.yaml
	kubectl apply -f deploy/k8s/40-scaled-worker.yaml

grafana: ## Open Grafana (port-forward, Ctrl+C to stop)
	kubectl port-forward -n monitoring svc/monitoring-grafana 3000:80

prometheus: ## Open Prometheus
	kubectl port-forward -n monitoring svc/monitoring-kube-prometheus-prometheus 9090:9090