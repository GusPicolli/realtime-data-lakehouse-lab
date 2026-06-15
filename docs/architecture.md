# DataStream Lab — Arquitetura

## Visão Geral de Ponta a Ponta

```
┌─────────────────────────────────────────────────────────────────────┐
│                    CAMADA DE INGESTÃO (Streaming)                   │
│                                                                      │
│  Data Generator (Python + Faker)                                   │
│         │                                                           │
│         └──→ Kafka Cluster (3 brokers)                             │
│              ├─ orders            (6 partições, RF=3)             │
│              ├─ payments          (4 partições, RF=3)             │
│              ├─ product-views     (8 partições, RF=3)             │
│              ├─ user-profiles     (4 partições, log compact)      │
│              └─ orders-dlq        (2 partições, retenção 30d)    │
│                                                                    │
└─────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────────┐
│              CAMADA DE PROCESSAMENTO STREAMING (PySpark)            │
│                                                                      │
│  Streaming Job: Kafka → Bronze (Delta Lake)                         │
│  - Checkpointing para exactly-once semantics                       │
│  - Escrita contínua (30s micro-batches)                            │
│  - Particionamento por event_date, region                          │
│                                                                    │
└─────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     BRONZE LAYER (Raw Data)                         │
│                     (MinIO + Delta Lake)                            │
│                                                                      │
│  ✓ Dados exatamente como chegam de Kafka                           │
│  ✓ Metadados de rastreabilidade (_ingested_at, _source)           │
│  ✓ Particionamento: /event_date=/region=/                         │
│  ✓ APPEND-only (dados históricos preservados)                     │
│                                                                    │
│  Tables:                                                           │
│  - s3a://bronze/orders/      (~500k rows/dia)                    │
│  - s3a://bronze/payments/    (~400k rows/dia)                    │
│  - s3a://bronze/product-views/ (~5M rows/dia)                   │
│  - s3a://bronze/user-profiles/ (state table, compacted)          │
│                                                                    │
└─────────────────────────────────────────────────────────────────────┘
                              │
                    ┌─────────┴─────────┐
                    ▼                   ▼
        ┌────────────────────┐  ┌────────────────────┐
        │  BATCH JOB (Airflow)  │  │  STREAMING JOB (contínuo)  │
        │  Diário @ 5h UTC      │  │                  │
        └────────────────────┘  └────────────────────┘
                    │
                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      SILVER LAYER (Cleaned)                         │
│                     (MinIO + Delta Lake)                            │
│                                                                      │
│  ✓ Deduplicação (manter só a versão mais recente)                 │
│  ✓ Limpeza (null handling, type casting, validação)              │
│  ✓ Enriquecimento (joins com dimensões)                          │
│  ✓ MERGE idempotente (safe para reprocessamento)                 │
│                                                                    │
│  Tables:                                                           │
│  - s3a://silver/orders/      (~400k rows/dia deduped)            │
│  - s3a://silver/payments/    (~380k rows/dia deduped)            │
│  - s3a://silver/product-views/ (~4.5M rows/dia)                │
│                                                                    │
│  Partitions: /event_date=/region=/                               │
│  Schema evolution: testes com V1 → V2 schemas                    │
│                                                                    │
└─────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────────┐
│                        GOLD LAYER (KPIs)                           │
│                     (MinIO + Delta Lake)                            │
│                                                                      │
│  ✓ Agregações por business keys (region, channel, date)           │
│  ✓ Baixa latência (~1s queries via DuckDB)                        │
│  ✓ Rápida para dashboards (Grafana)                              │
│                                                                    │
│  Tables:                                                           │
│  - s3a://gold/daily_revenue/  (região + canal + data)            │
│    Métricas: total_revenue, total_orders, AOV, unique_customers  │
│                                                                    │
│  Partitions: /event_date=/region=/                               │
│  Atualização: Overwrite diária (seguro pois calcula tudo)       │
│                                                                    │
│  Consumo: Dashboards Grafana, BI tools, Reports ad-hoc           │
│                                                                    │
└─────────────────────────────────────────────────────────────────────┘
                              │
                ┌─────────────┼─────────────┐
                ▼             ▼             ▼
           Grafana       DuckDB      BI Tools
          Dashboards     Queries     (Tableau, etc)
```

---

## Componentes por Camada

### 1️⃣ INFRAESTRUTURA

| Componente | Container/Pod | Porta | Função |
|------------|---|---|---|
| Zookeeper | confluentinc/cp-zookeeper | 2181 | Coordenação Kafka |
| Kafka (3x) | confluentinc/cp-kafka | 9092-9094 | Message broker |
| Schema Registry | confluentinc/cp-schema-registry | 8081 | Governança de schemas (Avro) |
| Kafka UI (AKHQ) | tchiotludo/akhq | 8080 | Interface visual |
| MinIO | minio/minio | 9000, 9001 | S3-compatible storage |
| Spark Master | bitnami/spark | 8082, 7077 | Coordinator |
| Spark Workers (2x) | bitnami/spark | 8081+ | Executores |

**Deployment:**
- **Fase 0 (Local):** Docker Compose em `docker-compose.yaml`
- **Fase 3+ (K8s):** Strimzi (Kafka), Helm charts, Spark Operator

### 2️⃣ DATA GENERATOR

**Código:** `producer/main.py` + `producer/generators/*.py`

Gera eventos contínuos para Kafka:
- **Orders** (~10 eventos/min): novo pedido, total, região, canal
- **Payments** (~8 eventos/min): status do pagamento, método, merchant
- **Product Views** (~50 eventos/min): page analytics, device, browser
- **User Profiles** (~1 evento/min): atualizações de perfil (log compaction)

**Configuração:** `producer/schemas/*.avsc` (Avro schemas versionados)

### 3️⃣ SPARK JOBS

**Código:** `spark-jobs/jobs/*.py`

| Job | Entrada | Saída | Frequência |
|-----|---------|-------|-----------|
| `bronze_ingestion.py` | CSV (MinIO) | Bronze Delta | Sob demanda |
| `streaming_orders.py` | Kafka topics | Bronze Delta | Contínuo (30s micro-batches) |
| `silver_processing.py` | Bronze Delta | Silver Delta | Diário (Airflow) |
| `gold_aggregation.py` | Silver Delta | Gold Delta | Diário (Airflow) |
| `delta_maintenance.py` | Todas as camadas | OPTIMIZE + VACUUM | Semanal (Airflow) |

**Configuração:** `spark-jobs/utils/spark_session.py` + `Dockerfile`

### 4️⃣ ORQUESTRAÇÃO

**Apache Airflow:** `dags/daily_medallion_pipeline.py`

DAG que roda diariamente @ 5h UTC:
1. `ingest_bronze` (se necessário)
2. `process_silver` → `build_gold` → `delta_maintenance`

### 5️⃣ OBSERVABILIDADE

**Monitoramento:**
- **Prometheus:** Coleta métricas de Kafka (JMX) e Spark
- **Grafana:** Dashboards de consumer lag, throughput, recursos
- **Grafana Loki:** Logs centralizados de todos os containers

**Alertas:** `monitoring/alerts/prometheus-rules.yaml`
- Consumer lag > 50k (warning) / > 200k (critical)
- Broker down
- Underreplicated partitions
- Disk pressure (MinIO)

---

## Fluxo de Dados Exemplo: Um Pedido

```
t=0s    | Python Faker gera: {"order_id": "abc123", "total": 99.80, ...}
        │ Serializador Avro valida contra schema V2
        │ Producer envia com key="user_id" para Kafka

t=0.5s  | Broker Kafka-1 recebe → replicar para Kafka-2, Kafka-3
        │ Schema Registry armazena: "orders-value-v2"

t=1s    | PySpark Streaming polling: "maxOffsetsPerTrigger=10000"
        │ Lê batches de 10k mensagens (30s de delay)
        │ Deserializa com SchemaRegistry (Avro)

t=30s   | Spark executa transformações:
        │ - Adiciona _ingested_at = current_timestamp()
        │ - Adds _source = "kafka-streaming"

        │ Escreve para Bronze em Delta Lake:
        │ s3a://bronze/orders/event_date=2024-01-15/region=BR-SP/part-00000.parquet
        │ Checksum: CDC (Change Data Capture) compacts o log

t=5h    | Airflow DAG dispara (5h UTC)
        │ Spark job lê Bronze, deduplica, limpa:
        │ - Remove duplicatas por order_id (window function)
        │ - Valida: total > 0, user_id not null
        │ - Limpa: upper(region), trim(values)

        │ MERGE para Silver:
        │ INSERT se new, UPDATE se order_id + event_type existir

t=5:30h | Spark job lê Silver, agrupa por region + channel + date:
        │ groupBy('event_date', 'region', 'channel').agg(
        │    sum('total') as total_revenue,
        │    count('order_id') as total_orders,
        │    avg('total') as avg_order_value,
        │    ...
        │ )
        │ Escreve (OVERWRITE) para Gold

t=5:45h | OPTIMIZE + VACUUM:
        │ - Consolida <130MB files (delta.targetFileSize)
        │ - Z-ORDER por (region, event_date)
        │ - Remove histórico > 7 dias

t=6h    | Dashboard Grafana lê Gold via DuckDB (sub-1s latência):
        │ SELECT * FROM delta_scan('s3://gold/daily_revenue/')
        │ WHERE event_date = CURRENT_DATE
        │ VISUALIZA: receita por região, canal, tendências
```

---

## Padrões Arquiteturais

### 1. Medallion Architecture (Bronze → Silver → Gold)

✅ **Benefício:** Separação clara de responsabilidades, debug facilitado

✅ **Dado cru:** Bronze preserva histórico completo, sem transformações

✅ **Dado limpo:** Silver remove duplicatas, validação, enriquecimento

✅ **Dado agregado:** Gold suporta queries rápidas sem re-computação

### 2. Log Compaction (Kafka + User Profiles)

✅ **Padrão:** User profile updates enviados para tópico compactado

✅ **Resultado:** Tópico mantém só a versão mais recente por user_id

✅ **Uso:** KTable em Kafka Streams, changelog streams, snapshot tables

### 3. DLQ (Dead Letter Queue)

✅ **Padrão:** Mensagens inválidas enviadas para `orders-dlq`

✅ **Razão:** Consumer não trava em dados ruins

✅ **Análise:** Reprocess manual após fix do schema/validação

### 4. Idempotência via MERGE (Delta Lake)

✅ **Padrão:** `MERGE` de Silver e Gold permite reprocessamento seguro

✅ **Risco:** Sem idempotência, rodar job 2x duplicaria dados

✅ **Implementação:** Upsert com chave natural (order_id, event_type)

### 5. Checkpointing (PySpark Streaming)

✅ **Padrão:** Spark armazena offsets em `s3a://checkpoints/orders-bronze/`

✅ **Benefit:** Restart sem duplicatas (exactly-once com transações)

✅ **Importante:** Checkpoint não sincronizável entre múltiplos drivers

---

## Considerações de Performance

| Componente | Gargalo Típico | Tuning |
|-----------|---|---|
| **Kafka Producer** | Network I/O | Aumentar `linger.ms`, `batch.size` |
| **Kafka Consumer** | Consumer lag | Aumentar replicas de task, `max.poll.records` |
| **PySpark Batch** | Shuffle (dados grandes) | Aumentar `spark.sql.shuffle.partitions` |
| **PySpark Streaming** | Micro-batch duration | Reduzir `trigger(processingTime=...)` |
| **Delta MERGE** | Reescrever partições | Particionar bem, Z-ORDER nas colunas de filtro |
| **MinIO (S3)** | Network latency | Colocar no mesmo datacenter |
| **Grafana Queries** | Query lenta no Gold | OPTIMIZE + Z-ORDER, índices no DuckDB |

---

## Próximos Passos

1. **Fase 0:** Rodar `docker-compose up` e ver tudo funcionando
2. **Fase 1:** Experimentar Kafka: consumers, schemas, DLQ
3. **Fase 2:** Debugar jobs Spark com Spark UI (`localhost:8082`)
4. **Fase 3:** Deploy em K8s (Minikube → Strimzi + Spark Operator)
5. **Fase 4:** Airflow orquestrando tudo + Observabilidade
6. **Fase 5:** Resiliência: mata brokers, vê o que quebra
