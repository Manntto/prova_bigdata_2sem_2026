"""Estágio pipeline: pipeline completo local (raw -> silver -> gold).

Delega ao job PySpark em modo local, espelhando os prefixos S3.
"""


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio pipeline. Retorna 0 em sucesso, != 0 em falha."""
    raise NotImplementedError("estágio pipeline ainda não implementado")
