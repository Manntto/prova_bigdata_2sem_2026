"""Estágio api: API REST (sem --output; aceita --port, default 8000).

Expõe endpoints sobre as camadas processadas (receita por categoria,
métricas por event_type).
"""


def main(input_path: str, port: int = 8000) -> int:
    """Executa o estágio api. Retorna 0 em sucesso, != 0 em falha."""
    raise NotImplementedError("estágio api ainda não implementado")
