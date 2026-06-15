# DataStream Lab — Pipeline de Dados Pessoal

Um projeto de estudo **completo** cobrindo **Apache Kafka**, **PySpark**, **Kubernetes** e infraestrutura de dados moderna.

## 🎯 Objetivo

Não é um projeto produção-ready, mas sim uma **jornada progressiva de aprendizado** — do Docker Compose local até um cluster Kubernetes funcional, passando por todos os padrões e gotchas reais que você encontrará no mercado.

**Stack:**
- **Streaming:** Apache Kafka 3.7+ (Strimzi no K8s)
- **Processamento:** PySpark 3.5+ (Batch + Streaming)
- **Storage:** MinIO (S3-compatible) + Delta Lake
- **Orquestração:** Apache Airflow + Spark Operator
- **Observabilidade:** Prometheus + Grafana + Loki
- **Infraestrutura:** Kubernetes (Minikube local → EKS em produção)

## 📋 Fase de Implementação

Este repositório está na **Fase 0 - 5** do plano:

- **Fase 0:** Docker Compose — todos os serviços rodando localmente
- **Fase 1:** Kafka em profundidade (producers, consumers, schemas, compaction, transactions)
- **Fase 2:** PySpark em profundidade (batch, streaming, Delta Lake, Medallion architecture)
- **Fase 3:** Kubernetes (Minikube, Strimzi, Spark Operator, Helm)
- **Fase 4:** Orquestração e observabilidade (Airflow, Prometheus, Grafana, Loki)
- **Fase 5:** Integração end-to-end e exercícios de resiliência

## 🚀 Quick Start (Fase 0 — Local com Docker Compose)

### Pré-requisitos

- Docker 24.0+
- Docker Compose 2.20+
- Python 3.10+ (para o producer)
- 10GB de RAM livres
- 30GB de espaço em disco

### Rodar tudo localmente

```bash
# 1. Clone e entre no diretório
git clone <this-repo>
cd datastream-lab

# 2. Suba todos os serviços
docker compose up -d

# 3. Aguarde ~30s para os serviços ficarem prontos
docker compose logs -f

# 4. Verifique a saúde
docker compose ps

# 5. Acesse as interfaces
- Kafka UI:       http://localhost:8080
- MinIO Console:  http://localhost:9001 (minioadmin / minioadmin)
- Spark Master:   http://localhost:8082

# 6. Rode um teste rápido
python producer/main.py --duration 60 --events-per-second 5

# 7. Verifique os eventos no Kafka UI
# Vá para http://localhost:8080, clique em "orders" topic, veja as mensagens

# 8. Limpe tudo quando quiser
docker compose down -v
```

### Próximas etapas (Fase 0)

- [ ] Entenda cada serviço: `docker compose ps` e analise os logs
- [ ] Reproduza os experimentos da **Fase 1** localmente (consumers, schemas, etc.)
- [ ] Leia a documentação de cada ferramenta enquanto experimenta

## 📂 Estrutura do Repositório

```
datastream-lab/
├── README.md                          # Este arquivo
├── docker-compose.yaml                # Fase 0: Ambiente local
├── Makefile                           # Comandos úteis (make help)
│
├── producer/                          # Data Generator (Kafka Producer)
│   ├── main.py                        # Entry point
│   ├── requirements.txt
│   ├── Dockerfile
│   ├── generators/
│   │   ├── order_generator.py
│   │   ├── payment_generator.py
│   │   ├── product_view_generator.py
│   │   └── user_profile_generator.py
│   └── schemas/                       # Avro schemas versionados
│
├── spark-jobs/                        # Jobs PySpark
│   ├── requirements.txt
│   ├── Dockerfile
│   ├── jobs/
│   │   ├── bronze_ingestion.py        # CSV → Delta Bronze
│   │   ├── silver_processing.py       # Delta Bronze → Silver (limpo)
│   │   ├── gold_aggregation.py        # Delta Silver → Gold (KPIs)
│   │   ├── streaming_orders.py        # Kafka → Delta Bronze (contínuo)
│   │   └── delta_maintenance.py       # OPTIMIZE + VACUUM
│   └── utils/
│       ├── spark_session.py           # Setup reutilizável
│       └── delta_utils.py             # Helpers para Delta Lake
│
├── k8s/                               # Manifests Kubernetes (Fase 3+)
│   ├── namespaces/
│   ├── kafka/
│   │   ├── kafka-cluster.yaml         # Strimzi Kafka
│   │   ├── schema-registry.yaml
│   │   └── topics/                    # KafkaTopic CRDs
│   ├── minio/
│   ├── spark-jobs/
│   └── rbac/
│
├── helm/                              # Helm Charts (Fase 3+)
│   ├── datalab-producer/
│   └── datalab-spark-jobs/
│
├── dags/                              # Apache Airflow DAGs (Fase 4+)
│   ├── daily_medallion_pipeline.py
│   ├── weekly_delta_maintenance.py
│   └── streaming_health_check.py
│
├── monitoring/                        # Observabilidade (Fase 4+)
│   ├── dashboards/
│   ├── alerts/
│   └── loki-queries.md
│
├── docs/                              # Documentação
│   ├── architecture.md
│   ├── kafka-runbook.md
│   ├── spark-tuning.md
│   └── k8s-cheatsheet.md
│
└── scripts/                           # Utilitários
    ├── setup.sh
    └── destroy.sh
```

## 🧪 Fase 0 — Experimentos Obrigatórios

Após rodar o docker-compose, execute esses experimentos para consolidar o aprendizado:

### 1. Entenda o Kafka

```bash
# Terminal 1: Produza eventos
docker compose exec kafka-1 \
  kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders
# Digite: {"order_id": "123", "total": 50.0}

# Terminal 2: Consuma
docker compose exec kafka-1 \
  kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning
```

### 2. Verifique Partições e Replicação

```bash
docker compose exec kafka-1 \
  kafka-topics.sh \
  --describe \
  --topic orders \
  --bootstrap-server localhost:9092
```

### 3. Teste Resiliência

```bash
# Mate um broker
docker stop datastream-lab-kafka-2-1

# Verifique o Kafka UI — veja o rebalanceamento acontecendo

# Reinicie
docker start datastream-lab-kafka-2-1
```

### 4. Leia e Escreva com Spark

```bash
# Veja spark-jobs/jobs/bronze_ingestion.py
python -m pip install pyspark delta-spark s3fs

# Conecte ao Spark local e teste
```

## 📚 Recursos por Fase

### Fase 0 — Docker Compose
- Docker Compose docs: https://docs.docker.com/compose/
- Confluent Platform: https://www.confluent.io/

### Fase 1 — Kafka
- *Kafka: The Definitive Guide* (2ª ed.) — O'Reilly
- Confluent Developer: https://developer.confluent.io/

### Fase 2 — PySpark
- *Learning Spark* (2ª ed.) — O'Reilly
- *Delta Lake: The Definitive Guide* — O'Reilly
- Databricks Academy: https://academy.databricks.com/

### Fase 3 — Kubernetes
- *Kubernetes in Action* (2ª ed.) — Manning
- Killer Shell: https://killercoda.com/
- Kubernetes Docs: https://kubernetes.io/docs/

## 🔧 Makefile

```bash
make help              # Veja todos os comandos
make up                # docker compose up -d
make down              # docker compose down
make logs              # docker compose logs -f
make ps                # Status dos serviços
make producer          # Rode o data generator
make spark-shell       # Entre no Spark shell local
make test              # Rode testes (fase 2+)
make clean             # Limpa volumes e dados
```

## 🚦 Critérios de Conclusão

Cada fase tem critérios claros:

**Fase 0:**
- [ ] `docker compose up -d` sobe tudo sem erros
- [ ] Kafka UI mostra tópicos e dados fluindo
- [ ] MinIO console acessível com buckets criados
- [ ] Spark job consegue ler do Kafka e escrever no MinIO

**Fase 1:**
- [ ] Producer com Avro + Schema Registry
- [ ] Consumer com DLQ
- [ ] Schema evolution testada (V1 → V2 backward compatible)
- [ ] Kafka Connect ingerindo CSV
- [ ] Dashboards Grafana mostrando consumer lag

**Fase 2:**
- [ ] Streaming Kafka → Bronze com checkpoint
- [ ] Batch Bronze → Silver com MERGE
- [ ] Batch Silver → Gold com agregações
- [ ] Time travel e SCD Type 2 funcionando
- [ ] OPTIMIZE + VACUUM rodando

**Fase 3:**
- [ ] Minikube rodando com Strimzi Kafka
- [ ] Spark Operator executando jobs
- [ ] Helm charts deployando componentes
- [ ] RBAC configurado
- [ ] HPA escalonando under load

**Fase 4:**
- [ ] Airflow DAG executando pipeline diário
- [ ] Grafana com dashboards completos
- [ ] Alerta de consumer lag disparando
- [ ] Loki com logs agregados

**Fase 5:**
- [ ] End-to-end funcionando
- [ ] Exercícios de resiliência passando
- [ ] Documentação completa
- [ ] Pronto para extensões (dbt, Flink, Iceberg, etc.)

## 💡 Dicas para o Aprendizado

1. **Leia o plano completo:** [datastream_lab_plano.md](../datastream_lab_plano.md)
2. **Não pule fases:** Docker Compose → Kafka → PySpark → K8s. Cada uma é requisito da próxima.
3. **Experimente bastante:** os exercícios são onde você realmente aprende.
4. **Use o Spark UI:** `localhost:8082` — é seu melhor amigo para entender performance.
5. **Debugue com logs:** `docker compose logs <service> -f` para ver o que está acontecendo.
6. **Documente o que aprender:** crie issues neste repo com descobertas interessantes.

## 🤝 Roadmap Pós-Conclusão

Uma vez que terminar o projeto completo, essas extensões naturais fazem sentido:

- **Apache Iceberg** — Alternativa ao Delta Lake, explore hidden partitioning e branching
- **Apache Flink** — Stream processing com estado complexo (windowing, joins estateful)
- **dbt** — Transformações SQL com linhagem, testes e documentação automática
- **Great Expectations** — Data quality na Silver layer
- **OpenTelemetry** — Distributed tracing do producer até a Gold layer
- **Terraform** — Provisionar o mesmo stack na AWS (EKS + MSK + S3)
- **MLflow** — Feature store usando as tabelas Gold

## ❓ FAQ

**P: Posso rodar tudo num computador pessoal?**
R: Sim, se tiver 10GB RAM livres e SSD. Docker Desktop com WSL2 (Windows) funciona bem.

**P: Quanto tempo leva?**
R: ~20 semanas a 10h/semana (equivalente 200h). Cada fase é independente — pode fazer em ritmo próprio.

**P: Preciso de cloud (AWS, GCP, Azure)?**
R: Não até a Fase 5. Depois, Terraform + EKS/GKE/AKS é natural.

**P: Já conheço Kafka/Spark, posso pular alguma fase?**
R: Pode começar em qualquer fase, mas recomendo fazer Fase 0 (docker-compose) para ter a base local.

**P: O que fazer depois?**
R: Leia "Roadmap Pós-Conclusão" acima. Ou aplique os conceitos em um projeto pessoal real.

---

**Boa sorte com seu aprendizado! 🚀**

Qualquer dúvida → Abra uma issue ou consulte a documentação em `docs/`.
