"""Estágio stream: processamento em streaming (Spark Structured Streaming).

Consome lotes de eventos simulando janela temporal e agrega métricas por
event_type.
"""


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio stream. Retorna 0 em sucesso, != 0 em falha."""
    raise NotImplementedError("estágio stream ainda não implementado")
