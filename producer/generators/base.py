"""Base class para geradores de eventos."""

from abc import ABC, abstractmethod
from datetime import datetime
import uuid


class EventGenerator(ABC):
    """Classe abstrata para geradores de eventos."""

    def __init__(self):
        """Inicializa o gerador."""
        pass

    @abstractmethod
    def generate(self) -> dict:
        """
        Gera um evento.

        Returns:
            dict: Evento estruturado pronto para ser serializado
        """
        pass

    @staticmethod
    def generate_id() -> str:
        """Gera um UUID único."""
        return str(uuid.uuid4())

    @staticmethod
    def current_timestamp_ms() -> int:
        """Retorna timestamp atual em milissegundos."""
        return int(datetime.now().timestamp() * 1000)
