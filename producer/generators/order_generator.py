"""Gerador de eventos de pedidos (orders)."""

import random
from faker import Faker
from .base import EventGenerator


class OrderGenerator(EventGenerator):
    """Gera eventos de criação de pedidos."""

    def __init__(self):
        super().__init__()
        self.fake = Faker(['pt_BR', 'en_US'])
        self.channels = ['web', 'mobile', 'app', 'api']
        self.regions = [
            'BR-SP', 'BR-RJ', 'BR-MG', 'BR-BA', 'BR-SC',
            'US-CA', 'US-NY', 'US-TX', 'MX-CDMX', 'AR-BA'
        ]

    def generate(self) -> dict:
        """Gera um evento de criação de pedido."""
        num_items = random.randint(1, 5)
        items = [
            {
                'product_id': random.randint(1, 1000),
                'quantity': random.randint(1, 10),
                'unit_price': round(random.uniform(10.0, 500.0), 2),
            }
            for _ in range(num_items)
        ]

        total = sum(item['quantity'] * item['unit_price'] for item in items)

        return {
            'event_id': self.generate_id(),
            'event_type': 'order_created',
            'timestamp': self.current_timestamp_ms(),
            'user_id': random.randint(1, 50000),
            'order_id': self.generate_id(),
            'items': items,
            'total': round(total, 2),
            'currency': random.choice(['BRL', 'USD', 'MXN', 'ARS']),
            'region': random.choice(self.regions),
            'channel': random.choice(self.channels),
            'customer_email': self.fake.email(),
        }
