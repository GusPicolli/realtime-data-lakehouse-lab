# Kafka Runbook — Como Operar o Kafka no DataStream Lab

## 🔍 Diagnóstico Rápido

### Verificar saúde dos brokers

```bash
# Local (docker-compose)
docker-compose exec kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Kubernetes
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

### Listar tópicos

```bash
docker-compose exec kafka-1 kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Descrever tópico (ver partições, replicação, líderes)

```bash
docker-compose exec kafka-1 kafka-topics.sh \
  --describe \
  --topic orders \
  --bootstrap-server localhost:9092
```

### Verificar consumer lag

```bash
docker-compose exec kafka-1 kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group orders-processor-v1 \
  --describe
```

---

## 🧪 Troubleshooting Comum

### Problema: Consumer lag crescente

**Sintomas:** Consumer group mostra lag > 10.000 mensagens

**Causas possíveis:**
1. Consumer parado/travado
2. Consumer processando muito devagar
3. Burst de eventos

**Solução:**
```bash
# 1. Verificar status do consumer
docker-compose ps data-generator

# 2. Verificar logs do consumer
docker-compose logs -f <consumer-name>

# 3. Se preso, resetar offset para latest
docker-compose exec kafka-1 kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group orders-processor-v1 \
  --reset-offsets \
  --to-latest \
  --execute
```

### Problema: Broker fora do ar

**Sintomas:** Um broker não aparece em `kafka-topics.sh --describe`

**Solução:**
```bash
# Se docker-compose:
docker-compose logs kafka-2  # Veja por quê não sobe

# Se Kubernetes:
kubectl describe pod kafka-cluster-kafka-1 -n kafka
kubectl logs kafka-cluster-kafka-1 -n kafka --previous
```

### Problema: Rebalanceamento longo

**Sintomas:** Consumer group demorando para rebalancear

**Causas:** Mensagens grandes, alta carga

**Tuning:**
```yaml
# Reduzir timeouts (docker-compose.yaml ou K8s config)
KAFKA_SESSION_TIMEOUT_MS: 30000       # reduzir de 45000
KAFKA_HEARTBEAT_INTERVAL_MS: 10000    # reduzir de 15000
```

---

## 🔧 Operações Comuns

### Criar novo tópico

```bash
# Docker Compose (imperativo)
docker-compose exec kafka-1 kafka-topics.sh \
  --create \
  --topic my-new-topic \
  --partitions 6 \
  --replication-factor 3 \
  --bootstrap-server localhost:9092

# Kubernetes (declarativo via CRD)
cat <<EOF | kubectl apply -f -
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: my-new-topic
  namespace: kafka
spec:
  partitions: 6
  replicas: 3
  config:
    retention.ms: "604800000"
EOF
```

### Aumentar replicação de tópico existente

```bash
docker-compose exec kafka-1 kafka-topics.sh \
  --alter \
  --topic orders \
  --replication-factor 3 \
  --bootstrap-server localhost:9092
```

### Deletar tópico

```bash
# Cuidado! Deleta dados
docker-compose exec kafka-1 kafka-topics.sh \
  --delete \
  --topic my-old-topic \
  --bootstrap-server localhost:9092
```

### Reprocessar tópico do início

```bash
docker-compose exec kafka-1 kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group orders-processor-v1 \
  --reset-offsets \
  --to-earliest \
  --execute
```

---

## 📊 Monitoramento com Prometheus + Grafana

### Métricas importantes a acompanhar

| Métrica | Como lê em Prometheus | O que significa |
|---------|----------------------|----------------|
| Consumer lag | `kafka_consumergroup_lag_sum` | Quantas mensagens não processadas |
| Throughput de entrada | `kafka_server_brokertopicmetrics_bytesin_total` | Bytes/segundo entrando |
| Replicas underreplicadas | `kafka_server_replicamanager_underreplicatedpartitions` | Partições sem replicação completa |
| Requisições | `kafka_server_requesthandlerpool_requesthandleravgidlepercent` | % threads livres (40-50% ideal) |

### PromQL queries úteis

```promql
# Taxa de lag crescente (alerta)
rate(kafka_consumergroup_lag_sum[5m]) > 0

# Broker com menos tráfego (possível falha)
rate(kafka_server_brokertopicmetrics_bytesin_total[1m]) < 1000000

# Partições sem replicação completa
kafka_server_replicamanager_underreplicatedpartitions > 0
```

---

## 🚨 SLOs (Service Level Objectives)

Defina alertas baseado em:

| SLO | Target | Alerta |
|-----|--------|--------|
| Consumer lag | < 5.000 msgs | > 50.000 msg → warning |
| Availabilidade Kafka | > 99.9% | Broker down > 2min |
| Latência P99 | < 100ms | > 500ms → warning |
| Replicação | RF=3 ativo | Qualquer underreplicated |

---

## 📝 Checkup Semanal

```bash
# 1. Saúde geral
docker-compose exec kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# 2. Todos os tópicos
docker-compose exec kafka-1 kafka-topics.sh --describe --bootstrap-server localhost:9092

# 3. Consumer groups e lag
docker-compose exec kafka-1 kafka-consumer-groups.sh --list --bootstrap-server localhost:9092

# 4. Tamanho de tópicos
docker-compose exec kafka-1 kafka-log-size.sh --broker-list localhost:9092

# 5. Disk usage do MinIO (complementar)
docker-compose exec minio mc du local --recursive
```

---

## 🆘 Escalação

Se não conseguir resolver com este runbook:

1. Coletar logs completos:
   ```bash
   docker-compose logs > kafka-logs.txt
   docker-compose exec kafka-1 tar czf kafka-state.tar.gz /var/lib/kafka/
   ```

2. Verificar Kafka UI em `http://localhost:8080` para visual

3. Consultar logs Prometheus/Grafana em `http://localhost:3000`

4. Revisar o [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)
