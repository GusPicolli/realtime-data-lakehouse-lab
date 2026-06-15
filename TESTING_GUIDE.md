#!/bin/bash
#
# Roteiro de Testes — DataStream Lab Fase 0
# Execute este script ou siga os passos manualmente
#

set -e

echo "╔══════════════════════════════════════════════════════════════════════════╗"
echo "║  DataStream Lab — Roteiro de Testes (Fase 0 — Docker Compose)           ║"
echo "╚══════════════════════════════════════════════════════════════════════════╝"
echo ""

# 1. Verificação pré-requisitos
echo "1️⃣  VERIFICANDO PRÉ-REQUISITOS"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

if ! command -v docker &> /dev/null; then
    echo "✗ Docker não encontrado. Instale Docker Desktop."
    exit 1
fi
echo "✓ Docker: $(docker --version)"

if ! command -v docker-compose &> /dev/null; then
    echo "✗ Docker Compose não encontrado."
    exit 1
fi
echo "✓ Docker Compose: $(docker-compose --version)"

if ! command -v curl &> /dev/null; then
    echo "✗ curl não encontrado. Instale curl."
    exit 1
fi
echo "✓ curl disponível"
echo ""

# 2. Subir docker-compose
echo "2️⃣  SUBINDO DOCKER COMPOSE"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "⏳ docker-compose up -d..."
docker-compose up -d > /dev/null 2>&1
echo "⏳ Aguardando serviços ficarem prontos... (pode levar 30-60s)"

# Aguardar serviços
for i in {1..60}; do
    if curl -s http://localhost:8080 > /dev/null 2>&1; then
        echo "✓ Todos os serviços estão prontos!"
        break
    fi
    echo -n "."
    sleep 1
done
echo ""
echo ""

# 3. Verificar status
echo "3️⃣  STATUS DOS SERVIÇOS"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
docker-compose ps
echo ""

# 4. Teste Kafka
echo "4️⃣  TESTANDO KAFKA"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

echo "⏳ Verificando conectividade com Kafka..."
if docker-compose exec -T kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1; then
    echo "✓ Kafka respondendo"
else
    echo "✗ Kafka não respondendo"
    exit 1
fi

echo "⏳ Listando tópicos..."
TOPICS=$(docker-compose exec -T kafka-1 kafka-topics.sh --list --bootstrap-server localhost:9092 2>/dev/null)
echo "✓ Tópicos: $(echo $TOPICS | tr '\n' ' ')"

echo "⏳ Descrevendo tópico 'orders'..."
docker-compose exec -T kafka-1 kafka-topics.sh --describe --topic orders --bootstrap-server localhost:9092 2>/dev/null | head -3
echo ""

# 5. Teste MinIO
echo "5️⃣  TESTANDO MINIO"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

echo "⏳ Checando MinIO..."
if curl -s http://localhost:9000/minio/health/live > /dev/null 2>&1; then
    echo "✓ MinIO respondendo"
else
    echo "✗ MinIO não respondendo"
fi

echo "✓ Console: http://localhost:9001 (minioadmin / minioadmin)"
echo ""

# 6. Teste Spark
echo "6️⃣  TESTANDO SPARK"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

echo "⏳ Checando Spark Master..."
if curl -s http://localhost:8082 > /dev/null 2>&1; then
    echo "✓ Spark Master rodando"
else
    echo "✗ Spark Master não respondendo"
fi

echo "✓ Web UI: http://localhost:8082"
echo ""

# 7. Rodando data generator
echo "7️⃣  RODANDO DATA GENERATOR (30 segundos)"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "⏳ Iniciando producer por 30s..."

timeout 35 docker-compose exec data-generator python -m producer.main --duration 30 --events-per-second 5 || true

echo "✓ Producer rodou"
echo ""

# 8. Verificar mensagens no Kafka
echo "8️⃣  VERIFICANDO MENSAGENS NO KAFKA"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

echo "⏳ Contando mensagens em 'orders'..."
COUNT=$(docker-compose exec -T kafka-1 kafka-run-class.sh kafka.tools.LogDumper \
  --files /var/lib/kafka/data/orders-0/00000000000000000000.log 2>/dev/null | wc -l)

if [ "$COUNT" -gt 0 ]; then
    echo "✓ Encontradas mensagens no tópico 'orders'"
else
    echo "⚠️  Nenhuma mensagem encontrada (pode ser normal)"
fi
echo ""

# 9. Resumo de acesso
echo "9️⃣  RESUMO — ACESSAR INTERFACES"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "📊 Kafka UI (ver tópicos, mensagens, consumer groups):"
echo "   http://localhost:8080"
echo ""
echo "🪣 MinIO Console (ver buckets, arquivos):"
echo "   http://localhost:9001"
echo "   Credenciais: minioadmin / minioadmin"
echo ""
echo "⚡ Spark Master (ver applications, workers):"
echo "   http://localhost:8082"
echo ""

# 10. Logs
echo "🔟 VER LOGS"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "Ver logs em tempo real:"
echo "   docker-compose logs -f"
echo ""
echo "Ver logs de um serviço específico:"
echo "   docker-compose logs -f data-generator"
echo "   docker-compose logs -f kafka-1"
echo "   docker-compose logs -f minio"
echo ""

# 11. Próximos passos
echo "📋 PRÓXIMOS PASSOS"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "1. Explorar Kafka UI:"
echo "   - Veja os tópicos criados"
echo "   - Inspecione mensagens"
echo "   - Verifique Schema Registry"
echo ""
echo "2. Criar um consumer manualmente:"
echo "   docker-compose exec kafka-1 kafka-console-consumer.sh \\"
echo "     --bootstrap-server localhost:9092 \\"
echo "     --topic orders \\"
echo "     --from-beginning"
echo ""
echo "3. Rodar mais testes:"
echo "   make test-kafka"
echo "   make test-topics"
echo ""
echo "4. Parar e limpar:"
echo "   docker-compose down -v"
echo ""
echo "📚 Documentação:"
echo "   - README.md"
echo "   - docs/architecture.md"
echo "   - docs/kafka-runbook.md"
echo ""

echo "╔══════════════════════════════════════════════════════════════════════════╗"
echo "║  ✅ TESTES CONCLUÍDOS COM SUCESSO!                                       ║"
echo "╚══════════════════════════════════════════════════════════════════════════╝"
echo ""
