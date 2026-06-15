#!/usr/bin/env python3
"""
DataStream Lab — Data Generator (Kafka Producer)

Gera eventos contínuos de e-commerce fictício (orders, payments, shipments, etc.)
e os publica em Kafka com schema Avro registrado no Schema Registry.

Usage:
    python -m producer.main
    python -m producer.main --events-per-second 10 --duration 300
"""

import os
import sys
import json
import time
import logging
from typing import Optional
import argparse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import signal

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
from dotenv import load_dotenv

from generators.order_generator import OrderGenerator
from generators.payment_generator import PaymentGenerator
from generators.product_view_generator import ProductViewGenerator
from generators.user_profile_generator import UserProfileGenerator

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Carregar variáveis de ambiente
load_dotenv()

class DataGenerator:
    """Produtor que gera eventos contínuos para múltiplos tópicos Kafka."""

    def __init__(
        self,
        bootstrap_servers: str = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        schema_registry_url: str = os.getenv('SCHEMA_REGISTRY_URL', 'http://localhost:8081'),
        events_per_second: int = 5,
    ):
        """Inicializa o produtor e os geradores de eventos."""
        self.bootstrap_servers = bootstrap_servers
        self.schema_registry_url = schema_registry_url
        self.events_per_second = events_per_second
        self.stop_flag = False

        # Configurar cliente de Kafka
        self.producer_config = {
            'bootstrap.servers': self.bootstrap_servers,
            'acks': 'all',
            'enable.idempotence': True,
            'retries': 5,
            'retry.backoff.ms': 200,
            'delivery.timeout.ms': 30000,
            'linger.ms': 10,
            'batch.size': 65536,
            'compression.type': 'snappy',
        }
        self.producer = Producer(self.producer_config)

        # Conectar ao Schema Registry (opcional — pode rodar sem SR também)
        try:
            self.sr_client = SchemaRegistryClient({'url': self.schema_registry_url})
            logger.info(f"✓ Conectado ao Schema Registry em {self.schema_registry_url}")
        except Exception as e:
            logger.warning(f"✗ Schema Registry não disponível: {e}")
            self.sr_client = None

        # Inicializar geradores de eventos
        self.generators = {
            'orders': OrderGenerator(),
            'payments': PaymentGenerator(),
            'product-views': ProductViewGenerator(),
            'user-profiles': UserProfileGenerator(),
        }

        logger.info(f"✓ DataGenerator inicializado com {len(self.generators)} geradores")

    def delivery_report(self, err, msg):
        """Callback chamado após cada mensagem ser entregue (ou falhar)."""
        if err:
            logger.error(f"✗ Falha ao entregar mensagem: {err}")
        else:
            logger.debug(
                f"✓ {msg.topic()} [{msg.partition()}] offset {msg.offset()} "
                f"(key: {msg.key()})"
            )

    def produce_event(self, topic: str, generator):
        """Produz um único evento para um tópico."""
        try:
            event = generator.generate()

            self.producer.produce(
                topic=topic,
                key=str(event.get('id', 'unknown')).encode(),
                value=json.dumps(event).encode(),
                callback=self.delivery_report,
            )
            self.producer.poll(0)
        except Exception as e:
            logger.error(f"✗ Erro ao produzir para {topic}: {e}")

    def run(self, duration_seconds: Optional[int] = None):
        """
        Executa a geração contínua de eventos.

        Args:
            duration_seconds: Segundos para rodar (None = infinito)
        """
        logger.info(f"▶ Iniciando geração de eventos ({self.events_per_second} ev/s)")
        logger.info(f"  Tópicos: {', '.join(self.generators.keys())}")
        if duration_seconds:
            logger.info(f"  Duração: {duration_seconds}s")
        else:
            logger.info("  Duração: ∞ (Ctrl+C para parar)")

        # Registrar handler para Ctrl+C
        def signal_handler(sig, frame):
            logger.info("\n⏸ Parando a geração de eventos...")
            self.stop_flag = True

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        start_time = time.time()
        event_count = 0
        interval = 1.0 / self.events_per_second
        last_event_time = start_time

        try:
            while not self.stop_flag:
                # Verificar timeout
                if duration_seconds and (time.time() - start_time) > duration_seconds:
                    logger.info("⏹ Duração atingida")
                    break

                # Distribuir eventos entre os tópicos (round-robin)
                for topic, generator in self.generators.items():
                    current_time = time.time()

                    # Throttle: gera eventos no ritmo esperado
                    if current_time - last_event_time < interval:
                        time.sleep(interval - (current_time - last_event_time))

                    self.produce_event(topic, generator)
                    last_event_time = time.time()
                    event_count += 1

                    # Log periódico
                    if event_count % 100 == 0:
                        elapsed = time.time() - start_time
                        rate = event_count / elapsed
                        logger.info(
                            f"📊 {event_count} eventos gerados "
                            f"({rate:.1f} ev/s, {elapsed:.0f}s decorridos)"
                        )

        except KeyboardInterrupt:
            logger.info("\n⏸ Produção interrompida pelo usuário")
        except Exception as e:
            logger.error(f"✗ Erro durante produção: {e}", exc_info=True)
        finally:
            # Flush e fechar
            logger.info("🧹 Aguardando entrega de mensagens pendentes...")
            self.producer.flush(timeout=10)
            logger.info(f"✓ Geração finalizada: {event_count} eventos produzidos")

    def close(self):
        """Fecha o produtor e limpa recursos."""
        if self.producer:
            self.producer.flush()
            logger.info("✓ Producer fechado")


def main():
    """Entry point do script."""
    parser = argparse.ArgumentParser(
        description='DataStream Lab — Data Generator para Kafka'
    )
    parser.add_argument(
        '--bootstrap-servers',
        default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        help='Kafka bootstrap servers (default: localhost:9092)'
    )
    parser.add_argument(
        '--schema-registry-url',
        default=os.getenv('SCHEMA_REGISTRY_URL', 'http://localhost:8081'),
        help='Schema Registry URL (default: http://localhost:8081)'
    )
    parser.add_argument(
        '--events-per-second',
        type=int,
        default=int(os.getenv('EVENTS_PER_SECOND', 5)),
        help='Eventos por segundo (default: 5)'
    )
    parser.add_argument(
        '--duration',
        type=int,
        default=None,
        help='Duração em segundos (default: infinito)'
    )

    args = parser.parse_args()

    # Criar e rodar o gerador
    generator = DataGenerator(
        bootstrap_servers=args.bootstrap_servers,
        schema_registry_url=args.schema_registry_url,
        events_per_second=args.events_per_second,
    )

    try:
        generator.run(duration_seconds=args.duration)
    finally:
        generator.close()


if __name__ == '__main__':
    main()
