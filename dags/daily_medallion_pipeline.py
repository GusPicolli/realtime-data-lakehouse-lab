"""
Apache Airflow DAG — Daily Medallion Pipeline

Orquestra os jobs diários: Bronze → Silver → Gold
Executa a cada dia às 5h (UTC).

Deploy:
    kubectl cp dags/daily_medallion_pipeline.py airflow-webserver:/opt/airflow/dags/
    # ou
    helm install airflow apache-airflow/airflow --values helm/airflow-values.yaml
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.utils.dates import days_ago

# ════════════════════════════════════════════════════════════════════════
# DAG Configuration
# ════════════════════════════════════════════════════════════════════════

DEFAULT_ARGS = {
    'owner': 'data-platform',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email': ['data-platform@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'execution_timeout': timedelta(hours=2),
}

DAG_KWARGS = {
    'dag_id': 'daily_medallion_pipeline',
    'description': 'Pipeline diário: Bronze → Silver → Gold',
    'default_args': DEFAULT_ARGS,
    'schedule_interval': '0 5 * * *',  # 5h UTC = 2h BRT
    'max_active_runs': 1,
    'catchup': False,
    'tags': ['batch', 'medallion', 'daily', 'production'],
}

# ════════════════════════════════════════════════════════════════════════
# Create DAG
# ════════════════════════════════════════════════════════════════════════

dag = DAG(**DAG_KWARGS)

# ════════════════════════════════════════════════════════════════════════
# Tasks
# ════════════════════════════════════════════════════════════════════════

start = DummyOperator(
    task_id='start',
    dag=dag,
)

# Bronze Ingestion — CSV files to Delta Lake
ingest_bronze = SparkKubernetesOperator(
    task_id='ingest_bronze',
    namespace='datalab',
    application_file='',  # Spec abaixo
    kubernetes_conn_id='kubernetes_default',
    dag=dag,
)

# Silver Processing — Transformações e limpeza
process_silver = SparkKubernetesOperator(
    task_id='process_silver',
    namespace='datalab',
    application_file='',
    kubernetes_conn_id='kubernetes_default',
    dag=dag,
)

# Gold Aggregation — KPIs diários
build_gold = SparkKubernetesOperator(
    task_id='build_gold',
    namespace='datalab',
    application_file='',
    kubernetes_conn_id='kubernetes_default',
    dag=dag,
)

# Delta Maintenance — OPTIMIZE + VACUUM
delta_maintenance = SparkKubernetesOperator(
    task_id='delta_maintenance',
    namespace='datalab',
    application_file='',
    kubernetes_conn_id='kubernetes_default',
    dag=dag,
)

end = DummyOperator(
    task_id='end',
    dag=dag,
)

# ════════════════════════════════════════════════════════════════════════
# Task Dependencies (DAG edges)
# ════════════════════════════════════════════════════════════════════════

start >> ingest_bronze >> process_silver >> build_gold >> delta_maintenance >> end

# ════════════════════════════════════════════════════════════════════════
# DAG Docstring (exibido em Airflow UI)
# ════════════════════════════════════════════════════════════════════════

dag.doc_md = """
## Daily Medallion Pipeline DAG

Executa o pipeline completo de dados em camadas:

### Tarefas:

1. **ingest_bronze**: Carrega CSV do MinIO para Delta Bronze
   - Fonte: `s3a://raw-files/`
   - Destino: `s3a://bronze/`
   - Duração esperada: 5-10 min

2. **process_silver**: Transforma dados do Bronze para Silver
   - Deduplicação, limpeza, validação
   - Merge idempotente (safe para re-rodar)
   - Duração: 10-15 min

3. **build_gold**: Agregações de KPIs para Gold
   - Receita, pedidos, AOV por região/canal
   - Duração: 5-10 min

4. **delta_maintenance**: OPTIMIZE + VACUUM de todas as camadas
   - Consolida small files
   - Remove histórico antigo (> 7 dias)
   - Duração: 5-20 min

### SLA:

- **Início esperado**: 05:00 UTC (02:00 BRT)
- **Duração total**: ~40 min
- **Alertas**: Se > 2h, falhar

### Reprocessamento:

Se precisar reprocessar uma data específica:

```bash
# Backfill de uma data
airflow dags backfill daily_medallion_pipeline \\
  --start-date 2024-01-15 \\
  --end-date 2024-01-15

# Testar DAG localmente
airflow dags test daily_medallion_pipeline 2024-01-15
```

### Monitoramento:

- Dashboard Grafana: "Daily Pipeline Status"
- Alertas: Consumer lag, Spark job failures, Delta table size
- Logs: Loki (todos os containers)

### Troubleshooting:

1. Job falhando?
   - Veja logs Spark em Loki: `{namespace="datalab", spark_role="driver"}`
   - Verifique MinIO storage disponível
   - Confirme conectividade com Kafka

2. Lag crescente?
   - DAG pode estar rodando muito devagar
   - Aumente # de executors no SparkApplication spec
   - Reduza volume de dados para teste

3. Delta tables inconsistentes?
   - Rode `FSCK REPAIR` ou delete e reprocess

---

**Mantido por**: Data Platform Team  
**Repositório**: github.com/datastream-lab/datastream-lab
"""
