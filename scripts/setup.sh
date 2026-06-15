#!/bin/bash
# DataStream Lab Setup Script

set -e

echo "════════════════════════════════════════════════════════════════════"
echo "DataStream Lab — Setup Initial"
echo "════════════════════════════════════════════════════════════════════"
echo ""

# Check pré-requisitos
echo "✓ Verificando pré-requisitos..."

if ! command -v docker &> /dev/null; then
    echo "✗ Docker não encontrado. Instale Docker Desktop."
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo "✗ Docker Compose não encontrado."
    exit 1
fi

echo "  ✓ Docker ${$(docker --version)}"
echo "  ✓ Docker Compose $(docker-compose --version)"
echo ""

# Criar diretórios necessários
echo "🗂  Criando diretórios..."
mkdir -p data/raw
mkdir -p data/cache
mkdir -p logs
echo "  ✓ Diretórios criados"
echo ""

# Construir imagens Docker
echo "🔨 Compilando imagens Docker..."
echo "  Produzindo producer..."
docker build -t datalab/producer:1.0.0 ./producer
echo "  ✓ Producer compilado"

echo "  Compilando spark-jobs..."
docker build -t datalab/spark-jobs:1.0.0 ./spark-jobs
echo "  ✓ Spark jobs compilado"
echo ""

# Iniciar serviços
echo "▶ Iniciando serviços com docker-compose..."
docker-compose up -d
echo "  ✓ Serviços iniciados"
echo ""

# Aguardar serviços ficarem prontos
echo "⏳ Aguardando serviços ficarem prontos..."
for i in {1..60}; do
    if curl -s http://localhost:8080 > /dev/null; then
        echo "  ✓ Kafka UI pronto"
        break
    fi
    if [ $i -eq 60 ]; then
        echo "  ⚠️  Timeout aguardando serviços"
    fi
    sleep 1
done
echo ""

# Teste rápido
echo "🧪 Rodando teste rápido de conectividade..."
if docker-compose exec -T kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1; then
    echo "  ✓ Kafka respondendo"
else
    echo "  ⚠️  Kafka não respondendo ainda (pode levar mais tempo)"
fi
echo ""

# Informações finais
echo "════════════════════════════════════════════════════════════════════"
echo "✓ Setup concluído com sucesso!"
echo "════════════════════════════════════════════════════════════════════"
echo ""
echo "📋 Próximos passos:"
echo ""
echo "1. Verifique os serviços:"
echo "   docker-compose ps"
echo ""
echo "2. Acesse as interfaces:"
echo "   - Kafka UI:       http://localhost:8080"
echo "   - MinIO Console:  http://localhost:9001 (minioadmin/minioadmin)"
echo "   - Spark Master:   http://localhost:8082"
echo ""
echo "3. Rode o data generator:"
echo "   make producer"
echo ""
echo "4. Veja logs:"
echo "   docker-compose logs -f data-generator"
echo ""
echo "5. Para parar:"
echo "   docker-compose down"
echo ""
echo "📚 Documentação:"
echo "   - README:        cat README.md"
echo "   - Makefile:      make help"
echo "   - Plano completo: cat ../datastream_lab_plano.md"
echo ""
