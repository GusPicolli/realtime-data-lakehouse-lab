FROM bitnamilegacy/spark:3.5.0

USER root

WORKDIR /app

# Instalar dependências do sistema
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copiar requirements e instalar
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copiar código
COPY . .

# Mudar de volta para user spark
USER 1001

# Default command (pode ser override no docker run/compose)
CMD ["python", "-m", "pyspark"]
