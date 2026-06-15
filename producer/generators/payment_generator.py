"""Gerador de eventos de pagamentos."""

import random
from faker import Faker
from .base import EventGenerator


class PaymentGenerator(EventGenerator):
    """Gera eventos de processamento de pagamentos."""

    def __init__(self):
        super().__init__()
        self.fake = Faker(['pt_BR', 'en_US'])
        self.payment_methods = ['credit_card', 'debit_card', 'pix', 'boleto', 'paypal']
        self.payment_statuses = ['approved', 'pending', 'declined', 'cancelled']
        self.statuses_weight = [80, 10, 8, 2]  # approved mais comum

    def generate(self) -> dict:
        """Gera um evento de pagamento."""
        status = random.choices(self.payment_statuses, weights=self.statuses_weight)[0]

        return {
            'event_id': self.generate_id(),
            'event_type': 'payment_processed',
            'timestamp': self.current_timestamp_ms(),
            'user_id': random.randint(1, 50000),
            'order_id': self.generate_id(),
            'payment_id': self.generate_id(),
            'amount': round(random.uniform(10.0, 5000.0), 2),
            'currency': random.choice(['BRL', 'USD', 'MXN', 'ARS']),
            'payment_method': random.choice(self.payment_methods),
            'status': status,
            'merchant_id': random.randint(1, 500),
            'processed_at': self.current_timestamp_ms(),
            'response_code': random.choice(['0', '1', '2', '3', '5', '12', '51', '53', '54']),
        }
