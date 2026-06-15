# 📑 Índice Completo — DataStream Lab

Guia rápido de todos os arquivos do projeto.

---

## 🎯 COMECE POR AQUI

| Arquivo | Propósito | Tempo |
|---------|-----------|-------|
| **[GETTING_STARTED.md](GETTING_STARTED.md)** | Guia visual com roadmap de aprendizado | 5 min |
| **[SUMMARY.txt](SUMMARY.txt)** | Resumo executivo do projeto | 2 min |
| **[quickstart.sh](quickstart.sh)** | Script automation (bash) | 10 min |

---

## 📖 DOCUMENTAÇÃO PRINCIPAL

### Quick Reference
| Arquivo | Conteúdo | Quando ler |
|---------|----------|-----------|
| **[README.md](README.md)** | Overview, quick start, FAQ | Primeiro |
| **[IMPLEMENTATION_SUMMARY.md](IMPLEMENTATION_SUMMARY.md)** | O que foi criado (checklist) | Depois do README |
| **[PROJECT_STATUS.md](PROJECT_STATUS.md)** | Status detalhado por fase | Para acompanhar progresso |

### Guias Técnicos
| Arquivo | Conteúdo | Quando ler |
|---------|----------|-----------|
| **[docs/architecture.md](docs/architecture.md)** | Fluxo de dados end-to-end, diagrama ASCII | Antes de rodar tudo |
| **[docs/kafka-runbook.md](docs/kafka-runbook.md)** | Troubleshooting, diagnostics, operações | Quando Kafka não funciona |
| **[TESTING_GUIDE.md](TESTING_GUIDE.md)** | Como testar tudo (roteiro com testes) | Para validar setup |

---

## 🐳 DOCKER COMPOSE (Fase 0)

### Core
| Arquivo | Função | Status |
|---------|--------|--------|
| **[docker-compose.yaml](docker-compose.yaml)** | Infra local: 10 serviços (Kafka, Spark, MinIO) | ✅ Pronto |
| **[.gitignore](.gitignore)** | Exclusões git (Python, Docker, K8s, dados) | ✅ Pronto |

### Makefile
| Arquivo | Função | Comandos principais |
|---------|--------|-------------------|
| **[Makefile](Makefile)** | CLI centralizado | `make help` / `make producer` / `make ps` |

---

## 📡 DATA GENERATOR (Producer Kafka)

Localização: `producer/`

| Arquivo | Função | Status |
|---------|--------|--------|
| **[producer/main.py](producer/main.py)** | Entry point do producer | ✅ Funcional |
| **[producer/requirements.txt](producer/requirements.txt)** | Dependências (confluent-kafka, faker) | ✅ Pronto |
| **[producer/Dockerfile](producer/Dockerfile)** | Docker image (Python 3.10 slim) | ✅ Pronto |
| **[producer/generators/base.py](producer/generators/base.py)** | Classe abstrata EventGenerator | ✅ Pronto |
| **[producer/generators/order_generator.py](producer/generators/order_generator.py)** | Gerador de pedidos | ✅ Funcional |
| **[producer/generators/payment_generator.py](producer/generators/payment_generator.py)** | Gerador de pagamentos | ✅ Funcional |
| **[producer/generators/product_view_generator.py](producer/generators/product_view_generator.py)** | Gerador de visualizações | ✅ Funcional |
| **[producer/generators/user_profile_generator.py](producer/generators/user_profile_generator.py)** | Gerador de perfis (log compaction) | ✅ Funcional |
| **[producer/schemas/order_created_v1.avsc](producer/schemas/order_created_v1.avsc)** | Schema Avro — Orders | ✅ Pronto |
| **[producer/schemas/payment_processed_v1.avsc](producer/schemas/payment_processed_v1.avsc)** | Schema Avro — Payments | ✅ Pronto |
| **[producer/schemas/product_viewed_v1.avsc](producer/schemas/product_viewed_v1.avsc)** | Schema Avro — Product views | ✅ Pronto |
| **[producer/schemas/user_profile_updated_v1.avsc](producer/schemas/user_profile_updated_v1.avsc)** | Schema Avro — User profiles | ✅ Pronto |

**Como usar:**
```bash
make producer              # Rodar por 1 hora
make producer-fast         # Rodar por 10 min (100 ev/s)
docker-compose exec data-generator python -m producer.main --duration 60 --events-per-second 5
```

---

## 🔥 SPARK JOBS (Batch + Streaming)

Localização: `spark-jobs/`

| Arquivo | Função | Status |
|---------|--------|--------|
| **[spark-jobs/requirements.txt](spark-jobs/requirements.txt)** | Dependências (pyspark, delta, s3fs) | ✅ Pronto |
| **[spark-jobs/Dockerfile](spark-jobs/Dockerfile)** | Docker image (bitnami/spark 3.5.0) | ✅ Pronto |
| **[spark-jobs/jobs/bronze_ingestion.py](spark-jobs/jobs/bronze_ingestion.py)** | CSV → Bronze (Delta) | ✅ Funcional |
| **[spark-jobs/jobs/silver_processing.py](spark-jobs/jobs/silver_processing.py)** | Bronze → Silver (limpo/dedup) | ✅ Funcional |
| **[spark-jobs/jobs/gold_aggregation.py](spark-jobs/jobs/gold_aggregation.py)** | Silver → Gold (KPIs) | ✅ Funcional |
| **[spark-jobs/jobs/streaming_orders.py](spark-jobs/jobs/streaming_orders.py)** | Kafka → Bronze (streaming) | ✅ Funcional |
| **[spark-jobs/jobs/delta_maintenance.py](spark-jobs/jobs/delta_maintenance.py)** | OPTIMIZE + VACUUM | ✅ Funcional |
| **[spark-jobs/utils/spark_session.py](spark-jobs/utils/spark_session.py)** | Setup reutilizável (MinIO + Delta) | ✅ Pronto |
| **[spark-jobs/utils/delta_utils.py](spark-jobs/utils/delta_utils.py)** | Helpers MERGE, OPTIMIZE, VACUUM | ✅ Pronto |

**Como usar:**
```bash
cd spark-jobs
python jobs/bronze_ingestion.py      # Local
spark-submit --master local[4] jobs/bronze_ingestion.py
```

---

## ☸️ KUBERNETES MANIFESTS (Fase 3)

Localização: `k8s/`

| Arquivo | Função | Status |
|---------|--------|--------|
| **[k8s/namespaces/namespaces.yaml](k8s/namespaces/namespaces.yaml)** | 5 namespaces | ✅ Pronto |
| **[k8s/kafka/kafka-cluster.yaml](k8s/kafka/kafka-cluster.yaml)** | Strimzi Kafka (3 brokers, ZK) | ✅ Pronto |
| **[k8s/kafka/topics/topics.yaml](k8s/kafka/topics/topics.yaml)** | 6 KafkaTopic CRDs | ✅ Pronto |
| **[k8s/minio/minio.yaml](k8s/minio/minio.yaml)** | MinIO Deployment + PVC + Job | ✅ Pronto |
| **[k8s/spark-jobs/spark-applications.yaml](k8s/spark-jobs/spark-applications.yaml)** | 2 SparkApplication examples | ✅ Pronto |
| **[k8s/rbac/spark-rbac.yaml](k8s/rbac/spark-rbac.yaml)** | ServiceAccount + Role + RoleBinding | ✅ Pronto |

**Como usar:**
```bash
kubectl apply -f k8s/namespaces/namespaces.yaml
kubectl apply -f k8s/kafka/kafka-cluster.yaml
kubectl apply -f k8s/minio/minio.yaml
```

---

## 🎁 HELM CHARTS

Localização: `helm/`

| Arquivo | Função | Status |
|---------|--------|--------|
| **[helm/datalab-producer/Chart.yaml](helm/datalab-producer/Chart.yaml)** | Metadata | ✅ Pronto |
| **[helm/datalab-producer/values.yaml](helm/datalab-producer/values.yaml)** | Default values (completo) | ✅ Pronto |
| **[helm/datalab-producer/values-dev.yaml](helm/datalab-producer/values-dev.yaml)** | Dev overrides | ✅ Pronto |

**Como usar:**
```bash
helm install datalab-producer ./helm/datalab-producer -n datalab --create-namespace
```

---

## 🔄 AIRFLOW (Fase 4)

Localização: `dags/`

| Arquivo | Função | Status |
|---------|--------|--------|
| **[dags/daily_medallion_pipeline.py](dags/daily_medallion_pipeline.py)** | DAG principal (Bronze→Silver→Gold) | ✅ Pronto |

**Características:**
- Schedule: `0 5 * * *` (5h UTC)
- Tasks: 4 (ingest → silver → gold → maintenance)
- Operador: SparkKubernetesOperator

---

## 📊 MONITORAMENTO (Fase 4)

Localização: `monitoring/`

| Arquivo | Função | Status |
|---------|--------|--------|
| **[monitoring/alerts/prometheus-rules.yaml](monitoring/alerts/prometheus-rules.yaml)** | PrometheusRules (10+ alertas) | ✅ Pronto |
| **[monitoring/dashboards/](monitoring/dashboards/)** | Placeholders para JSON (importar IDs) | 🟡 Template |

**Alertas inclusos:**
- Kafka consumer lag (high/critical)
- Broker down
- Underreplicated partitions
- High CPU/Memory/Disk
- Spark job failures

---

## 📚 DOCUMENTAÇÃO TÉCNICA

Localização: `docs/`

| Arquivo | Conteúdo | Tamanho |
|---------|----------|--------|
| **[docs/architecture.md](docs/architecture.md)** | Fluxo end-to-end, ASCII diagrams, performance matrix | 500+ linhas |
| **[docs/kafka-runbook.md](docs/kafka-runbook.md)** | Troubleshooting, diagnostics, PromQL queries | 300+ linhas |

---

## 🛠️ SCRIPTS

Localização: `scripts/`

| Arquivo | Função | Status |
|---------|--------|--------|
| **[scripts/setup.sh](scripts/setup.sh)** | Setup inicial (check prereqs, build images, start compose) | ✅ Pronto |

---

## 📋 OUTROS ARQUIVOS IMPORTANTES

| Arquivo | Função | Quando ler |
|---------|--------|-----------|
| **GETTING_STARTED.md** | Guia visual + roadmap | Primeiro (👈) |
| **SUMMARY.txt** | Resumo executivo | Segundo |
| **README.md** | Overview + quick start | Terceiro |
| **PROJECT_STATUS.md** | Status detalhado | Referência |
| **IMPLEMENTATION_SUMMARY.md** | Checklist técnico | Referência |
| **TESTING_GUIDE.md** | Roteiro de testes | Quando testar |
| **INDEX.md** | Este arquivo | Sempre que precisar encontrar algo |

---

## 🎯 FLUXOS DE USO COMUNS

### "Quero começar agora"
1. Ler: **GETTING_STARTED.md**
2. Executar: `docker-compose up -d`
3. Rodar: `make producer`
4. Acessar: http://localhost:8080

### "Preciso debugar Kafka"
1. Ver logs: `docker-compose logs -f kafka-1`
2. Ler: **docs/kafka-runbook.md**
3. Acessar: http://localhost:8080 (Kafka UI)

### "Quero rodar PySpark"
1. Ler: **docs/architecture.md** (entender o fluxo)
2. Executar: `cd spark-jobs && python jobs/bronze_ingestion.py`
3. Acessar: http://localhost:8082 (Spark UI)

### "Vou deploy em Kubernetes"
1. Ler: **GETTING_STARTED.md** (Fase 3)
2. Aplicar: `kubectl apply -f k8s/namespaces/`
3. Deploy Strimzi, MinIO, Spark

### "Qual arquivo modifica?"
- **Lógica de eventos:** `producer/generators/*.py`
- **Lógica de pipeline:** `spark-jobs/jobs/*.py`
- **Configuração:** `docker-compose.yaml` (local), `k8s/*.yaml` (K8s)
- **Helm values:** `helm/datalab-producer/values.yaml`
- **DAG Airflow:** `dags/daily_medallion_pipeline.py`

---

## 📊 ESTATÍSTICAS DO PROJETO

| Métrica | Valor |
|---------|-------|
| Arquivos Python | ~15 |
| Arquivos YAML (K8s + Docker) | ~12 |
| Linhas de código | ~4.500 |
| Documentação (linhas) | ~1.500 |
| Docker images | 2 |
| Kubernetes manifests | 6 |
| Helm charts | 1 |
| Spark jobs | 5 |
| Prometheus rules | 10+ |
| Event generators | 4 |

---

## ✅ QUICK CHECKLIST

- [x] Docker Compose (10 serviços)
- [x] Data Generator (4 tipos eventos)
- [x] PySpark jobs (5 completos)
- [x] Kubernetes manifests
- [x] Helm charts
- [x] Airflow DAG
- [x] Prometheus rules
- [x] Documentação completa
- [x] Makefile (30+ targets)
- [x] Quick start scripts

---

## 🔗 REFERÊNCIA RÁPIDA

### Comandos Mais Usados
```bash
make help                           # Ver todos os comandos
docker-compose up -d                # Subir tudo
docker-compose ps                   # Ver status
make producer                       # Gerar dados
docker-compose logs -f <service>    # Ver logs
docker-compose down -v              # Parar tudo

http://localhost:8080               # Kafka UI
http://localhost:9001               # MinIO (minioadmin/minioadmin)
http://localhost:8082               # Spark Master
```

### Diretórios importantes
```
producer/           → Data Generator
spark-jobs/         → PySpark pipeline
k8s/                → Kubernetes manifests
helm/               → Helm charts
dags/               → Airflow DAGs
monitoring/         → Prometheus, Grafana, Loki
docs/               → Documentação técnica
```

---

**Versão:** 1.0.0  
**Última atualização:** 2024-01-15  
**Status:** ✅ Completo
