"""Gerador de eventos de perfis de usuário (log compaction)."""

import random
from faker import Faker
from .base import EventGenerator


class UserProfileGenerator(EventGenerator):
    """
    Gera eventos de atualização de perfis de usuário.

    Estes eventos são enviados para um tópico com log compaction habilitado,
    criando uma visão materializada do estado mais recente de cada usuário
    (SCD Type 1).
    """

    def __init__(self):
        super().__init__()
        self.fake = Faker(['pt_BR', 'en_US'])
        self.regions = [
            'BR-SP', 'BR-RJ', 'BR-MG', 'BR-BA', 'BR-SC',
            'US-CA', 'US-NY', 'US-TX', 'MX-CDMX', 'AR-BA'
        ]
        self.account_statuses = ['active', 'inactive', 'suspended', 'deleted']
        self.status_weights = [85, 10, 3, 2]

    def generate(self) -> dict:
        """Gera um evento de atualização de perfil de usuário."""
        user_id = random.randint(1, 50000)

        return {
            'user_id': user_id,  # Chave para log compaction
            'event_type': 'user_profile_updated',
            'timestamp': self.current_timestamp_ms(),
            'email': self.fake.email(),
            'full_name': self.fake.name(),
            'registration_date': int(self.fake.date_time().timestamp() * 1000),
            'region': random.choice(self.regions),
            'account_status': random.choices(
                self.account_statuses,
                weights=self.status_weights
            )[0],
            'total_orders': random.randint(0, 500),
            'total_spent': round(random.uniform(0, 100000), 2),
            'preferred_payment_method': random.choice([
                'credit_card', 'debit_card', 'pix', 'boleto'
            ]),
            'marketing_opt_in': random.choice([True, False]),
            'last_login_at': self.current_timestamp_ms() - random.randint(0, 30 * 24 * 3600 * 1000),
        }
