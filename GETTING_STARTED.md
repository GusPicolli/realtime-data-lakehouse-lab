# 🚀 Começando com DataStream Lab

Bem-vindo! Este é um **projeto completo de estudo** sobre arquitetura de dados em streaming com **Kafka**, **PySpark**, e **Kubernetes**.

---

## ⚡ Quick Start (5 minutos)

### 1. Requisitos
```bash
✓ Docker & Docker Compose (v2+)
✓ 4GB RAM disponível
✓ 20GB disco livre
```

### 2. Subir ambiente local
```bash
cd datastream-lab
docker-compose up -d
```

### 3. Acessar interfaces
- **Kafka UI:** http://localhost:8080
- **MinIO:** http://localhost:9001 (minioadmin/minioadmin)
- **Spark Master:** http://localhost:8082

### 4. Gerar dados
```bash
make producer    # Roda por 1 hora com 5 eventos/segundo
```

### 5. Visualizar
Abra http://localhost:8080 e veja os tópicos sendo populados em tempo real!

---

## 📋 Estrutura do Projeto

```
📦 datastream-lab/
├── 🐳 docker-compose.yaml       ← Toda a infra local (Kafka, Spark, MinIO)
├── 📖 README.md                 ← Documentação principal
├── 🚀 quickstart.sh             ← Script automation
│
├── 📁 producer/                 ← Data Generator
│   └── main.py                  ← Produz 4 tipos de eventos para Kafka
│
├── 📁 spark-jobs/               ← PySpark pipeline
│   └── jobs/
│       ├── bronze_ingestion.py  ← Raw data ingestion
│       ├── silver_processing.py ← Data cleaning
│       ├── gold_aggregation.py  ← Business KPIs
│       └── ...
│
├── 📁 k8s/                      ← Kubernetes manifests
│   ├── kafka/                   ← Strimzi Kafka cluster
│   ├── spark-jobs/              ← Spark Operator
│   └── monitoring/              ← Prometheus + Grafana
│
└── 📁 docs/
    ├── architecture.md          ← Diagrama end-to-end
    └── kafka-runbook.md         ← Troubleshooting guide
```

---

## 🎯 Roadmap de Aprendizado

### Fase 0: Fundação Local ✅ (Pronto agora!)
**Objetivo:** Entender como tudo funciona localmente com docker-compose

- [x] Docker Compose rodando (Zookeeper, Kafka, MinIO, Spark)
- [x] Data Generator produzindo eventos Kafka
- [x] Kafka UI mostrando tópicos
- [x] MinIO armazenando dados

**Tempo:** ~15 minutos  
**Comando:** `docker-compose up -d && make producer`

---

### Fase 1: Kafka Deep Dive 📚 (Próximo)
**Objetivo:** Dominar Kafka — tópicos, partições, consumer groups, schemas

**Experimentos:**
- [ ] Criar tópicos manualmente com diferentes # partições
- [ ] Monitorar consumer lag em tempo real
- [ ] Testar schema evolution com Schema Registry
- [ ] Implementar DLQ (Dead Letter Queue)
- [ ] Estudar log compaction

**Recursos:**
- 📖 `docs/kafka-runbook.md` — Troubleshooting & operações
- 📖 `producer/schemas/` — Avro schemas versionados
- 🔗 [Confluent Kafka Docs](https://docs.confluent.io)

---

### Fase 2: PySpark Deep Dive 🔥 (Recomendado)
**Objetivo:** Dominar PySpark — Batch, Streaming, Delta Lake, Tuning

**Experimentos:**
- [ ] Rodar bronze_ingestion.py localmente
- [ ] Monitorar em http://localhost:8082 (Spark UI)
- [ ] Testar time travel em Delta Lake
- [ ] Implementar SCD Type 2 (Slowly Changing Dimensions)
- [ ] Otimizar com OPTIMIZE + Z-ORDER

**Recursos:**
- 📖 `spark-jobs/jobs/` — 5 jobs funcionais (Bronze→Silver→Gold)
- 📖 `spark-jobs/utils/` — Helpers reutilizáveis
- 🔗 [Databricks Academy](https://academy.databricks.com)
- 🔗 [Delta Lake Docs](https://delta.io/learn/)

---

### Fase 3: Kubernetes ⚙️ (Avançado)
**Objetivo:** Fazer tudo rodar em Kubernetes com Strimzi + Spark Operator

**Steps:**
- [ ] Instalar Minikube: `minikube start --cpus=6 --memory=10240`
- [ ] Deploy Strimzi: `helm install strimzi-operator ...`
- [ ] Deploy Kafka cluster: `kubectl apply -f k8s/kafka/`
- [ ] Deploy MinIO com PVC: `kubectl apply -f k8s/minio/`
- [ ] Rodar SparkApplications: `kubectl apply -f k8s/spark-jobs/`

**Recursos:**
- 📖 `k8s/` — 6 manifests Kubernetes prontos
- 🔗 [Strimzi Operator](https://strimzi.io)
- 🔗 [Spark Operator](https://github.com/GoogleCloudPlatform/spark-on-k8s-operator)

---

### Fase 4: Observabilidade 📊 (Importante)
**Objetivo:** Monitorar, alertar e debugar com Prometheus, Grafana, Loki

**Setup:**
- [ ] Deploy Prometheus + Grafana via Helm
- [ ] Importar Grafana dashboards
- [ ] Configurar alertas (consumer lag, broker down, etc)
- [ ] Deploy Loki para logs centralizados

**Recursos:**
- 📖 `monitoring/alerts/prometheus-rules.yaml` — 10+ alertas
- 📖 `monitoring/dashboards/` — Placeholders para JSON

---

### Fase 5: Pipeline End-to-End 🎯 (Integração)
**Objetivo:** Toda a pipeline rodando automaticamente: Kafka → Spark → Aggregation

**Setup:**
- [ ] Deploy Apache Airflow via Helm
- [ ] DAG `daily_medallion_pipeline.py` scheduleado
- [ ] Bronze → Silver → Gold rodando diariamente @ 5h UTC
- [ ] Exercícios de resiliência (matar brokers, etc)

**Recursos:**
- 📖 `dags/daily_medallion_pipeline.py` — DAG pronto
- 🔗 [Airflow Docs](https://airflow.apache.org)

---

## 🔧 Comandos Mais Usados

### Docker Compose

```bash
docker-compose up -d              # Subir tudo
docker-compose ps                 # Status dos serviços
docker-compose logs -f            # Ver logs em tempo real
docker-compose down -v            # Parar e limpar tudo

docker-compose exec kafka-1 bash  # Shell em um container
```

### Make (recomendado!)

```bash
make help                         # Ver todos os comandos
make ps                          # Status
make logs                        # Logs
make producer                    # Rodar producer 1h @ 5 ev/s
make producer-fast              # Rodar producer 10min @ 100 ev/s
make test-kafka                 # Testes Kafka
make down                        # Parar tudo
```

### Spark (local)

```bash
cd spark-jobs
python jobs/bronze_ingestion.py
python jobs/silver_processing.py
python jobs/gold_aggregation.py
```

### Kubernetes (depois)

```bash
kubectl get pods -n datalab              # Ver pods
kubectl logs -f pod-name -n datalab      # Ver logs
kubectl describe pod pod-name -n datalab # Detalhes
kubectl apply -f k8s/                    # Deploy manifests
```

---

## 📚 Documentação

| Arquivo | Quando ler |
|---------|-----------|
| **README.md** | Primeiro (overview geral) |
| **docs/architecture.md** | Para entender o fluxo de dados |
| **docs/kafka-runbook.md** | Quando precisa debugar Kafka |
| **PROJECT_STATUS.md** | Para ver o que foi implementado |
| **IMPLEMENTATION_SUMMARY.md** | Para detalhes técnicos |

---

## ❓ FAQ

### P: Por onde começo?
**A:** Comece com o Quick Start (5 min) acima, depois leia `docs/architecture.md`

### P: Preciso de cloud (AWS)?
**A:** Não até Fase 3+. Fases 0-2 rodam localmente com docker-compose.

### P: Quanto tempo leva?
**A:** ~200 horas total (20 semanas @ 10h/semana). Pode fazer em ritmo próprio.

### P: Posso pular fases?
**A:** Pode começar em qualquer fase, mas recomendo fazer Fase 0 primeiro.

### P: Como debugo um erro?
**A:** 
1. Ver logs: `docker-compose logs -f <service>`
2. Acessar Kafka UI: http://localhost:8080
3. Consultar `docs/kafka-runbook.md`

### P: Tudo roda em produção?
**A:** Não! Fase 0 é local/desenvolvimento. Fase 3+ (K8s) é para produção.

### P: Posso rodar em M1/ARM?
**A:** Sim, todos os images têm suporte multi-arch.

---

## 🎓 Recursos Externos Curados

### Kafka
- [Confluent Kafka The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)
- [Confluent Academy (free)](https://developer.confluent.io/learn/)
- [Kafka Docs](https://kafka.apache.org/documentation/)

### PySpark
- [Databricks Academy (free)](https://academy.databricks.com/)
- [PySpark Docs](https://spark.apache.org/docs/latest/api/python/)
- [Delta Lake Docs](https://delta.io/)

### Kubernetes
- [Kubernetes 101](https://kubernetes.io/docs/concepts/overview/)
- [Strimzi Operator](https://strimzi.io/docs/)
- [Spark Operator](https://github.com/GoogleCloudPlatform/spark-on-k8s-operator)

### Apache Airflow
- [Airflow Official Docs](https://airflow.apache.org/docs/)
- [Astronomer Academy](https://academy.astronomer.io/)

---

## 🐛 Troubleshooting

### Docker Compose não sobe
```bash
# Limpar estado antigo
docker-compose down -v

# Verificar ports
lsof -i :8080  # Kafka UI
lsof -i :9000  # MinIO
lsof -i :8082  # Spark Master

# Tentar de novo
docker-compose up -d
```

### Kafka UI mostra erro de conexão
```bash
# Aguardar 30-60s (bootstrap é lento)
docker-compose logs kafka-1

# Ou reiniciar
docker-compose restart kafka-1
```

### MinIO não conecta
```bash
# Verificar bucket
docker-compose exec minio mc ls minio/

# Reiniciar se necessário
docker-compose restart minio
```

### Spark job falha
```bash
# Ver logs detalhados
docker-compose logs spark-master

# Acessar UI: http://localhost:8082
# E clicar no job que falhou
```

---

## ✨ Próximas Ações

1. **Agora:** `docker-compose up -d` + `make producer`
2. **1h depois:** Ler `docs/architecture.md`
3. **Dia 2:** Fazer experimentos de Fase 1 (Kafka deep dive)
4. **Semana 2:** Executar Spark jobs (Fase 2)
5. **Semana 3+:** Deploy em K8s (Fase 3)

---

## 📞 Suporte

- 📖 Leia `docs/` primeiro (respostas para 90% das dúvidas)
- 🔍 Veja logs: `docker-compose logs -f`
- 🌐 Acesse interfaces web (localhost:8080, 9001, 8082)
- 💬 Pergunte! (Não há dúvidas boas ou ruins)

---

**Bom aprendizado! 🚀**

Próximo: `docker-compose up -d`
