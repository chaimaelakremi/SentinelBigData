# Sentinel Lake. `make help` liste les commandes.
SHELL := /bin/bash
DC := docker compose
ALL := --profile core --profile speed --profile serving --profile orchestration --profile monitoring
MAIN := --profile core --profile speed --profile serving
SCENARIO ?= force_brute
DUREE ?= 120
include $(wildcard .env)
.DEFAULT_GOAL := help
.PHONY: voyage help env build up down seed batch stream demo attack test bench status clean airflow monitoring docs logs

help: ## Affiche cette aide
	@grep -hE '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-12s %s\n", $$1, $$2}'
env:
	@[ -f .env ] || { sed "s/^HOST_UID=.*/HOST_UID=$$(id -u)/; s/^HOST_GID=.*/HOST_GID=$$(id -g)/" .env.example > .env; echo ".env créé"; }
	@mkdir -p data evidence
build: env ## Construit les images du projet
	$(DC) $(MAIN) build
up: env ## Démarre Hadoop, Hive, Spark, Kafka et Cassandra
	$(DC) $(MAIN) up -d --wait $$($(DC) $(MAIN) config --services | grep -vE '^(stream-|producer|kafka-init|api)')
	$(DC) $(MAIN) up -d kafka-init api
down: ## Arrête tout, conserve les données
	$(DC) $(ALL) down
seed: env ## Génère 60 jours d'historique et les référentiels PostgreSQL
	$(DC) run --rm --no-deps -T generator python -m generator.history --seed $(GEN_SEED) --days $(GEN_DAYS) --scale $(GEN_SCALE) $(if $(END),--end $(END))
	$(DC) run --rm --no-deps -T generator python -m generator.reference > data/reference.sql
	docker exec -i sl-postgres psql -q -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d medinapay < data/reference.sql
batch: ## Lance la chaîne batch complète jusqu'à Cassandra
	docker exec sl-gateway bash scripts/batch.sh all 2>&1 | grep -E '"event"|Error|Exception|jours copiés'; exit $${PIPESTATUS[0]}
stream: ## Démarre les jobs de streaming et le producteur
	$(DC) $(MAIN) up -d stream-bronze stream-speed producer
demo: up stream status ## Tout démarre, puis affiche les adresses utiles
	@echo "Tableau de bord : http://localhost:$(PORT_API)"
attack: ## Lance une attaque simulée : make attack SCENARIO=exfiltration DUREE=120
	docker exec sl-producer python -m generator.attack $(SCENARIO) --duration $(DUREE)
voyage: ## Démonstration du voyage dans le temps d'Iceberg (environ 25 s)
	@SUB_MEM=1200m bash scripts/sub.sh 2 spark/batch/demo_voyage.py | grep --line-buffered -vE '^\{'
test: ## Lance toutes les suites de tests
	bash scripts/test.sh
bench: ## Rejoue les mesures (environ 35 minutes)
	bash bench/run_all.sh
airflow: ## Démarre Airflow (profil orchestration)
	$(DC) --profile orchestration up -d --build airflow
monitoring: ## Démarre Prometheus et Grafana (profil monitoring)
	$(DC) --profile monitoring up -d
docs: ## Régénère rapport et présentation à partir de livrables/equipe.yml
	bash scripts/docs.sh
status: ## État des services et de la frontière batch/speed
	@$(DC) $(ALL) ps --format 'table {{.Name}}\t{{.Status}}'
	@curl -sf localhost:$(PORT_API)/api/platform | python3 -c "import sys,json; d=json.load(sys.stdin); s=d['state']; print('covered_until :', s and s['covered_until']); [print(' ', j['job'], 'il y a', j['age_s'], 's, délai p95', j.get('latency_p95') or 'non mesuré', 'ms' if j.get('latency_p95') else '') for j in d['jobs']]" || echo "API indisponible"
logs: ## Suit les journaux des jobs de streaming
	$(DC) $(MAIN) logs -f --tail 50 stream-bronze stream-speed producer
clean: ## Supprime conteneurs, volumes et données DE CE PROJET uniquement
	$(DC) $(ALL) down -v --remove-orphans
	rm -rf data/raw data/ground_truth data/live_state.json data/reference.sql
