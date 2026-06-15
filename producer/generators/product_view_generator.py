"""Gerador de eventos de visualização de produtos."""

import random
from faker import Faker
from .base import EventGenerator


class ProductViewGenerator(EventGenerator):
    """Gera eventos de visualização de páginas de produtos."""

    def __init__(self):
        super().__init__()
        self.fake = Faker(['pt_BR', 'en_US'])
        self.device_types = ['desktop', 'mobile', 'tablet']
        self.browsers = ['Chrome', 'Firefox', 'Safari', 'Edge', 'Opera']
        self.regions = [
            'BR-SP', 'BR-RJ', 'BR-MG', 'BR-BA', 'BR-SC',
            'US-CA', 'US-NY', 'US-TX', 'MX-CDMX', 'AR-BA'
        ]

    def generate(self) -> dict:
        """Gera um evento de visualização de produto."""
        session_duration = random.randint(5, 600)  # em segundos

        return {
            'event_id': self.generate_id(),
            'event_type': 'product_viewed',
            'timestamp': self.current_timestamp_ms(),
            'user_id': random.randint(1, 50000),
            'session_id': self.generate_id(),
            'product_id': random.randint(1, 1000),
            'product_category': random.choice([
                'electronics', 'clothing', 'home', 'sports', 'books',
                'beauty', 'toys', 'food'
            ]),
            'product_price': round(random.uniform(10.0, 5000.0), 2),
            'device_type': random.choice(self.device_types),
            'browser': random.choice(self.browsers),
            'region': random.choice(self.regions),
            'session_duration_seconds': session_duration,
            'referrer': random.choice([
                'organic_search', 'paid_search', 'direct', 'social', 'email', 'referral'
            ]),
            'time_on_page_seconds': random.randint(1, session_duration),
        }
