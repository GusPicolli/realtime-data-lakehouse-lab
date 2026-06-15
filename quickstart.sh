#!/bin/bash
#
# DataStream Lab — Quick Start Automation Script
# Este script automatiza todos os passos iniciais
#

set -e

# Cores para output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Functions
print_header() {
    echo -e "${BLUE}╔════════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${BLUE}║${NC} $1"
    echo -e "${BLUE}╚════════════════════════════════════════════════════════════════╝${NC}"
    echo ""
}

print_step() {
    echo -e "${GREEN}▶${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}⚠${NC} $1"
}

print_success() {
    echo -e "${GREEN}✓${NC} $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

# Detectar OS
if [[ "$OSTYPE" == "linux-gnu"* ]]; then
    OS="linux"
elif [[ "$OSTYPE" == "darwin"* ]]; then
    OS="mac"
elif [[ "$OSTYPE" == "msys" || "$OSTYPE" == "cygwin" ]]; then
    OS="windows"
else
    OS="unknown"
fi

# Main script
clear

print_header "🚀 DataStream Lab — Quick Start"

# 1. Prerequisites check
print_header "Step 1: Checking Prerequisites"

check_command() {
    if command -v $1 &> /dev/null; then
        print_success "$1 found"
        return 0
    else
        print_error "$1 not found"
        return 1
    fi
}

MISSING=0

if ! check_command docker; then
    MISSING=1
    echo "   Install: https://www.docker.com/products/docker-desktop"
fi

if ! check_command docker-compose; then
    MISSING=1
    echo "   Install: docker-compose (usually with Docker Desktop)"
fi

if ! check_command make; then
    MISSING=1
    echo "   Install: GNU Make"
    case "$OS" in
        linux)
            echo "   Ubuntu: sudo apt-get install build-essential"
            echo "   CentOS: sudo yum install make"
            ;;
        mac)
            echo "   macOS: brew install make"
            ;;
    esac
fi

if [ $MISSING -eq 1 ]; then
    print_error "Please install missing tools and try again"
    exit 1
fi

print_success "All prerequisites met"
echo ""

# 2. Starting docker-compose
print_header "Step 2: Starting Docker Compose"

print_step "docker-compose up -d"
docker-compose up -d

print_step "Waiting for services to be ready (this may take 30-60s)..."
sleep 3

READY=0
for i in {1..60}; do
    if curl -s http://localhost:8080 > /dev/null 2>&1; then
        READY=1
        break
    fi
    echo -n "."
    sleep 1
done

echo ""

if [ $READY -eq 1 ]; then
    print_success "All services are ready"
else
    print_error "Services did not start in time. Checking logs..."
    docker-compose logs
    exit 1
fi

echo ""

# 3. Verify services
print_header "Step 3: Verifying Services"

print_step "Checking docker-compose status..."
docker-compose ps
echo ""

# 4. Kafka check
print_header "Step 4: Testing Kafka"

print_step "Checking Kafka cluster..."
if docker-compose exec -T kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1; then
    print_success "Kafka is responding"
else
    print_error "Kafka is not responding"
    exit 1
fi

print_step "Topics in cluster:"
TOPICS=$(docker-compose exec -T kafka-1 kafka-topics.sh --list --bootstrap-server localhost:9092 2>/dev/null)
for topic in $TOPICS; do
    echo "   - $topic"
done

echo ""

# 5. MinIO check
print_header "Step 5: Testing MinIO"

print_step "Checking MinIO..."
if curl -s http://localhost:9000/minio/health/live > /dev/null 2>&1; then
    print_success "MinIO is responding"
    echo "   Console: http://localhost:9001"
    echo "   Credentials: minioadmin / minioadmin"
else
    print_warning "MinIO may still be starting..."
fi

echo ""

# 6. Running producer
print_header "Step 6: Running Data Generator (30 seconds)"

print_step "Starting producer..."
timeout 35 docker-compose exec data-generator python -m producer.main --duration 30 --events-per-second 5 2>&1 | tail -20 || true

print_success "Producer completed"
echo ""

# 7. Web interface links
print_header "Step 7: Access Web Interfaces"

echo -e "${BLUE}Kafka UI:${NC}"
echo "   http://localhost:8080"
echo "   See topics, messages, consumer groups, schema registry"
echo ""

echo -e "${BLUE}MinIO Console:${NC}"
echo "   http://localhost:9001"
echo "   Username: minioadmin"
echo "   Password: minioadmin"
echo ""

echo -e "${BLUE}Spark Master:${NC}"
echo "   http://localhost:8082"
echo "   See workers and applications"
echo ""

# 8. Useful commands
print_header "Step 8: Useful Commands"

echo "View logs:"
echo "   docker-compose logs -f                    # All services"
echo "   docker-compose logs -f data-generator     # Producer"
echo "   docker-compose logs -f kafka-1            # Kafka broker 1"
echo ""

echo "Consumer (manual test):"
echo "   docker-compose exec kafka-1 kafka-console-consumer.sh \\"
echo "     --bootstrap-server localhost:9092 --topic orders --from-beginning"
echo ""

echo "Scale workers:"
echo "   docker-compose up -d --scale spark-worker=3"
echo ""

echo "Stop everything:"
echo "   docker-compose down -v"
echo ""

# 9. Next steps
print_header "Step 9: Next Steps"

echo "1. 📖 Read the documentation:"
echo "   - README.md (overview)"
echo "   - docs/architecture.md (system design)"
echo "   - docs/kafka-runbook.md (troubleshooting)"
echo ""

echo "2. 🧪 Run more tests:"
echo "   make test-kafka"
echo "   make test-topics"
echo ""

echo "3. 🔄 Run producer again:"
echo "   make producer        # 1 hour"
echo "   make producer-fast   # 10 min, 100 events/sec"
echo ""

echo "4. 🧩 Deploy to Kubernetes:"
echo "   minikube start --cpus=6 --memory=10240"
echo "   make k8s-apply-all"
echo ""

echo "5. 📊 View Spark jobs:"
echo "   http://localhost:8082"
echo ""

# Final message
print_header "✅ Setup Complete!"

echo -e "${GREEN}Your DataStream Lab environment is ready!${NC}"
echo ""
echo "Next command to run:"
echo -e "${YELLOW}  open http://localhost:8080${NC}  (Kafka UI)"
echo ""
