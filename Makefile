.PHONY: help up down logs ps test clean producer spark-shell k8s-up k8s-down

# ═══════════════════════════════════════════════════════════════════════════
# DOCKER COMPOSE (Fase 0 — Local)
# ═══════════════════════════════════════════════════════════════════════════

help:
	@echo "📋 DataStream Lab — Makefile"
	@echo ""
	@echo "🐳 DOCKER COMPOSE (Fase 0)"
	@echo "  make up                    - Suba todos os serviços"
	@echo "  make down                  - Derrube todos os serviços"
	@echo "  make logs                  - Veja logs de todos os serviços"
	@echo "  make ps                    - Status dos serviços"
	@echo "  make clean                 - Remove volumes e dados"
	@echo "  make producer              - Rode o data generator por 60s"
	@echo "  make test-kafka            - Teste básico de Kafka"
	@echo ""
	@echo "🧪 TESTES"
	@echo "  make test                  - Rode testes de integração"
	@echo ""
	@echo "☸️ KUBERNETES (Fase 3+)"
	@echo "  make k8s-up                - Suba Minikube e manifests"
	@echo "  make k8s-down              - Derrube Minikube"
	@echo "  make k8s-status            - Status do cluster K8s"
	@echo ""

up:
	@echo "▶ Subindo serviços com docker compose..."
	docker compose up -d
	@echo "✓ Serviços iniciados"
	@echo ""
	@echo "Acesse:"
	@echo "  Kafka UI:       http://localhost:8080"
	@echo "  MinIO Console:  http://localhost:9001 (admin/minioadmin)"
	@echo "  Spark Master:   http://localhost:8082"
	@echo ""

down:
	@echo "⏹ Derrubando serviços..."
	docker compose down
	@echo "✓ Serviços parados"

ps:
	@docker compose ps

logs:
	docker compose logs -f

logs-%:
	docker compose logs -f $*

clean:
	@echo "🧹 Removendo volumes e dados..."
	docker compose down -v
	@echo "✓ Limpeza concluída"

restart:
	@echo "🔄 Reiniciando serviços..."
	docker compose restart
	@echo "✓ Serviços reiniciados"

# ═══════════════════════════════════════════════════════════════════════════
# DATA GENERATOR
# ═══════════════════════════════════════════════════════════════════════════

producer:
	@echo "▶ Rodando data generator por 60 segundos..."
	docker compose exec -it data-generator python main.py --duration 60 --events-per-second 5

producer-fast:
	@echo "▶ Rodando data generator rápido (20 ev/s) por 30s..."
	docker compose exec -it data-generator python main.py --duration 30 --events-per-second 20

# ═══════════════════════════════════════════════════════════════════════════
# TESTES KAFKA
# ═══════════════════════════════════════════════════════════════════════════

test-kafka:
	@echo "🧪 Teste de conectividade Kafka..."
	docker compose exec kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:9092

test-topics:
	@echo "📋 Listando tópicos..."
	docker compose exec kafka-1 kafka-topics.sh --list --bootstrap-server localhost:9092

# ═══════════════════════════════════════════════════════════════════════════
# TESTES GERAIS
# ═══════════════════════════════════════════════════════════════════════════

test:
	@echo "🧪 Rodando testes de integração..."
	@which pytest > /dev/null || (echo "pytest não encontrado"; exit 1)
	pytest tests/ -v --tb=short

# ═══════════════════════════════════════════════════════════════════════════
# KUBERNETES (Fase 3+)
# ═══════════════════════════════════════════════════════════════════════════

k8s-start:
	@echo "☸️  Iniciando Minikube..."
	minikube start --driver=docker --cpus=6 --memory=10240 --disk-size=40g
	@echo "✓ Minikube iniciado"

k8s-stop:
	@echo "☸️  Parando Minikube..."
	minikube stop

k8s-delete:
	@echo "☸️  Deletando Minikube..."
	minikube delete

k8s-status:
	@echo "☸️  Status do Minikube:"
	minikube status
	@echo ""
	@echo "Nodes:"
	kubectl get nodes
	@echo ""
	@echo "Namespaces:"
	kubectl get ns

k8s-apply-namespaces:
	@echo "☸️  Criando namespaces..."
	kubectl apply -f k8s/namespaces/namespaces.yaml
	@echo "✓ Namespaces criados"

k8s-apply-kafka:
	@echo "☸️  Deployando Kafka (Strimzi)..."
	kubectl apply -f k8s/kafka/kafka-cluster.yaml
	@echo "✓ Kafka cluster em progresso"

k8s-apply-minio:
	@echo "☸️  Deployando MinIO..."
	kubectl apply -f k8s/minio/minio.yaml
	@echo "✓ MinIO em progresso"

k8s-apply-rbac:
	@echo "☸️  Configurando RBAC para Spark..."
	kubectl apply -f k8s/rbac/spark-rbac.yaml
	@echo "✓ RBAC configurado"

# ═══════════════════════════════════════════════════════════════════════════
# DEVELOPMENT
# ═══════════════════════════════════════════════════════════════════════════

dev-install:
	@echo "📦 Instalando dependências de desenvolvimento..."
	pip install -r producer/requirements.txt
	pip install -r spark-jobs/requirements.txt
	pip install pytest pytest-cov black flake8
	@echo "✓ Dependências instaladas"

format:
	@echo "🎨 Formatando código com black..."
	black producer/ spark-jobs/

lint:
	@echo "🔍 Linting com flake8..."
	flake8 producer/ spark-jobs/ --max-line-length=120

# ═══════════════════════════════════════════════════════════════════════════
# BUILD
# ═══════════════════════════════════════════════════════════════════════════

build-producer:
	@echo "🔨 Building Docker image do producer..."
	docker build -t datalab/producer:1.0.0 ./producer

build-spark-jobs:
	@echo "🔨 Building Docker image do spark-jobs..."
	docker build -t datalab/spark-jobs:1.0.0 ./spark-jobs

build-all: build-producer build-spark-jobs
	@echo "✓ Todas as imagens compiladas"

# ═══════════════════════════════════════════════════════════════════════════
# UTILS
# ═══════════════════════════════════════════════════════════════════════════

version:
	@echo "DataStream Lab v0.1.0"

# Default
.DEFAULT_GOAL := help
