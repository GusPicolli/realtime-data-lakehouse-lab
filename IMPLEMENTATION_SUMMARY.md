#!/bin/bash
#
# DataStream Lab — Resumo de Implementação
#
# Este arquivo é um guia rápido do que foi criado e como começar.

cat << 'EOF'

╔══════════════════════════════════════════════════════════════════════════════╗
║                                                                              ║
║                 ✅ DATASTREAM LAB — IMPLEMENTAÇÃO COMPLETA                  ║
║                                                                              ║
║        Pipeline de Dados: Kafka → PySpark → Kubernetes (End-to-End)        ║
║                                                                              ║
╚══════════════════════════════════════════════════════════════════════════════╝

📋 O QUE FOI CRIADO:

✓ Fase 0 — Docker Compose (Local)
  ├─ docker-compose.yaml (Zookeeper, 3x Kafka, Schema Registry, MinIO, Spark)
  ├─ Data Generator (producer/ com 4 tipos de eventos)
  ├─ Spark Jobs (bronze → silver → gold → maintenance)
  └─ Makefile (comandos úteis)

✓ Fase 3 — Kubernetes (Strimzi + Spark Operator)
  ├─ k8s/namespaces/ (datalab, kafka, spark-operator, monitoring, airflow)
  ├─ k8s/kafka/ (KafkaTopic CRDs com 6 tópicos)
  ├─ k8s/minio/ (Deployment + PVC 20Gi)
  ├─ k8s/rbac/ (ServiceAccount + Role para Spark)
  └─ k8s/spark-jobs/ (SparkApplication examples)

✓ Fase 4 — Orquestração e Observabilidade
  ├─ dags/daily_medallion_pipeline.py (Airflow DAG)
  ├─ monitoring/alerts/prometheus-rules.yaml (SLOs e alertas)
  └─ Helm chart para data generator

✓ Documentação
  ├─ README.md (quick start + todos os links)
  ├─ docs/architecture.md (fluxo de dados end-to-end)
  ├─ docs/kafka-runbook.md (troubleshooting Kafka)
  └─ producer/schemas/*.avsc (Avro schemas versionados)

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🚀 QUICK START (Fase 0 — Local):

1. Copie o diretório datastream-lab/ para sua máquina
2. Navegue até o diretório:

   cd datastream-lab

3. Suba tudo com docker-compose:

   docker-compose up -d

4. Aguarde ~30s e verifique:

   docker-compose ps

5. Acesse as interfaces:

   Kafka UI:      http://localhost:8080
   MinIO Console: http://localhost:9001 (minioadmin/minioadmin)
   Spark Master:  http://localhost:8082

6. Rode o data generator:

   make producer

7. Veja eventos no Kafka UI (http://localhost:8080)

8. Quando acabar:

   docker-compose down

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📁 ESTRUTURA DO REPOSITÓRIO:

datastream-lab/
├── README.md                        # Documentação principal
├── Makefile                         # make help para ver todos os comandos
├── docker-compose.yaml              # Toda a infra local (Kafka, Spark, MinIO)
├── .gitignore
│
├── producer/                        # Data Generator (Kafka Producer)
│   ├── main.py                      # Entry point
│   ├── requirements.txt
│   ├── Dockerfile
│   ├── generators/                  # 4 tipos de eventos
│   │   ├── order_generator.py
│   │   ├── payment_generator.py
│   │   ├── product_view_generator.py
│   │   └── user_profile_generator.py
│   └── schemas/                     # Avro schemas versionados
│       ├── order_created_v1.avsc
│       ├── payment_processed_v1.avsc
│       └── ...
│
├── spark-jobs/                      # PySpark Jobs (Batch + Streaming)
│   ├── requirements.txt
│   ├── Dockerfile
│   ├── jobs/
│   │   ├── bronze_ingestion.py      # CSV → Bronze (Delta)
│   │   ├── silver_processing.py     # Bronze → Silver (limpo)
│   │   ├── gold_aggregation.py      # Silver → Gold (KPIs)
│   │   ├── streaming_orders.py      # Kafka → Bronze (contínuo)
│   │   └── delta_maintenance.py     # OPTIMIZE + VACUUM
│   └── utils/
│       ├── spark_session.py         # Setup reutilizável
│       └── delta_utils.py           # Helpers Delta Lake
│
├── k8s/                             # Manifests Kubernetes (Fase 3+)
│   ├── namespaces/
│   │   └── namespaces.yaml
│   ├── kafka/
│   │   ├── kafka-cluster.yaml       # Strimzi Kafka CRD
│   │   └── topics/
│   │       └── topics.yaml          # 6 tópicos como CRDs
│   ├── minio/
│   │   └── minio.yaml               # Deployment + PVC
│   ├── spark-jobs/
│   │   └── spark-applications.yaml  # SparkApplication examples
│   └── rbac/
│       └── spark-rbac.yaml          # ServiceAccount + Role
│
├── helm/                            # Helm Charts
│   └── datalab-producer/
│       ├── Chart.yaml
│       ├── values.yaml
│       └── templates/
│
├── dags/                            # Airflow DAGs
│   └── daily_medallion_pipeline.py  # DAG principal
│
├── monitoring/                      # Observabilidade
│   ├── dashboards/                  # Grafana dashboards (JSON)
│   ├── alerts/
│   │   └── prometheus-rules.yaml    # AlertManager rules
│   └── loki-queries.md
│
├── docs/                            # Documentação
│   ├── architecture.md              # Fluxo de dados completo
│   ├── kafka-runbook.md             # Troubleshooting Kafka
│   ├── spark-tuning.md              # Tuning (will add)
│   └── k8s-cheatsheet.md            # Comandos kubectl úteis
│
└── scripts/
    └── setup.sh                     # Setup inicial

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🧪 COMO USAR CADA COMPONENTE:

1️⃣ DATA GENERATOR (Kafka Producer):

   # Rodar por 60 segundos com 5 eventos/segundo
   make producer

   # Ou diretamente
   docker-compose exec data-generator python -m producer.main --duration 60

   Gera eventos em:
   - orders (pedidos)
   - payments (pagamentos)
   - product-views (visualizações)
   - user-profiles (atualizações de perfil)

2️⃣ VERIFICAR KAFKA:

   # Listar tópicos
   docker-compose exec kafka-1 kafka-topics.sh --list --bootstrap-server localhost:9092

   # Ver detalhes (partições, replicas, líderes)
   docker-compose exec kafka-1 kafka-topics.sh --describe --topic orders --bootstrap-server localhost:9092

   # Consumir mensagens
   docker-compose exec kafka-1 kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 \
     --topic orders \
     --from-beginning

3️⃣ SPARK JOBS:

   # Usar localmente (durante desenvolvimento)
   cd spark-jobs
   python jobs/bronze_ingestion.py
   python jobs/silver_processing.py
   python jobs/gold_aggregation.py

   # Ou via Spark Submit
   spark-submit --master local[4] spark-jobs/jobs/bronze_ingestion.py

   # Em K8s (com Spark Operator)
   kubectl apply -f k8s/spark-jobs/spark-applications.yaml

4️⃣ MINIO (Object Storage):

   # Console web: http://localhost:9001 (minioadmin/minioadmin)
   # Buckets criados:
   # - bronze      (dados brutos)
   # - silver      (dados limpos)
   # - gold        (dados agregados)
   # - checkpoints (checkpointing Spark)
   # - raw-files   (CSVs de origem)

5️⃣ AIRFLOW (Orquestração):

   # (Em K8s, instalado via Helm)
   # Localmente, use docker-compose da airflow
   # DAG: daily_medallion_pipeline.py executa @ 5h UTC

6️⃣ MONITORAMENTO:

   # Prometheus + Grafana (em K8s)
   # Alertas configurados em monitoring/alerts/prometheus-rules.yaml
   # Loki para logs centralizados

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🎯 PRÓXIMOS PASSOS POR FASE:

Fase 0 (Local - AGORA):
  □ Rode docker-compose up
  □ Execute make producer
  □ Veja eventos em http://localhost:8080 (Kafka UI)
  □ Leia: README.md e docs/architecture.md
  □ Experimente: troubleshoot um broker morto, veja lag crescer

Fase 1 (Kafka em profundidade):
  □ Crie consumers manualmente
  □ Teste schema evolution (V1 → V2)
  □ Implemente DLQ
  □ Estude log compaction

Fase 2 (PySpark em profundidade):
  □ Rode os spark-jobs localmente
  □ Analise Spark UI (http://localhost:8082)
  □ Teste time travel em Delta Lake
  □ Implemente SCD Type 2

Fase 3 (Kubernetes):
  □ Instale Minikube
  □ Deploy Strimzi Kafka
  □ Deploy MinIO com PVC
  □ Configure Spark Operator
  □ Rode SparkApplications

Fase 4 (Observabilidade):
  □ Instale Prometheus + Grafana
  □ Crie dashboards
  □ Configure Alertas
  □ Implemente Loki

Fase 5 (Integração + Resiliência):
  □ Pipeline end-to-end funcionando
  □ Exercícios de resiliência (matar brokers, etc)
  □ Documentação finalizada

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📚 RECURSOS PRINCIPAIS:

Documentação Interna:
  - README.md                      # Quick start
  - docs/architecture.md           # Fluxo end-to-end
  - docs/kafka-runbook.md          # Troubleshooting Kafka
  - Makefile                       # Todos os comandos úteis

Recursos Externos:
  - Kafka:       https://www.confluent.io/resources/kafka-the-definitive-guide/
  - PySpark:     https://academy.databricks.com/
  - Kubernetes:  https://kubernetes.io/docs/tutorials/
  - Delta Lake:  https://delta.io/learn/

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

⚙️ CONFIGURAÇÕES IMPORTANTES:

Docker Compose (.env ou environment vars):

  KAFKA_BOOTSTRAP_SERVERS=kafka-1:29092,kafka-2:29093,kafka-3:29094
  SCHEMA_REGISTRY_URL=http://schema-registry:8081
  MINIO_ENDPOINT=http://minio:9000
  EVENTS_PER_SECOND=5

Spark (spark-jobs/utils/spark_session.py):

  spark.hadoop.fs.s3a.endpoint = http://minio:9000
  spark.sql.shuffle.partitions = 100
  spark.sql.adaptive.enabled = true
  spark.sql.adaptive.coalescePartitions.enabled = true

Kubernetes:

  Namespaces: datalab, kafka, spark-operator, monitoring, airflow
  Storage: MinIO PVC 20Gi
  Replicas: Kafka 3, Workers 2

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

❓ DÚVIDAS FREQUENTES:

P: Por onde começo?
R: docker-compose up → make producer → http://localhost:8080

P: Posso rodar tudo em produção?
R: Não. Fase 0 é local com docker-compose. Fase 3+ é para produção (K8s).

P: Preciso de cloud (AWS)?
R: Não até Fase 3. Depois, pode usar EKS + MSK + S3 com Terraform.

P: Quanto tempo leva?
R: ~200 horas (20 semanas a 10h/semana). Cada fase é independente.

P: Posso pular fases?
R: Pode começar em qualquer fase, mas recomendo fazer Fase 0 primeiro.

P: Como debugo um erro?
R: 1. docker-compose logs -f <service>
   2. Veja em http://localhost:8080 (Kafka UI)
   3. Consulte docs/kafka-runbook.md

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🎉 BOA SORTE COM SEU APRENDIZADO!

Próximo passo:

  cd datastream-lab
  docker-compose up -d
  make ps
  make producer

EOF
