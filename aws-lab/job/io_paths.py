"""Mapeamento de camadas (raw/silver/gold) para caminhos concretos.

Funções puras: dado um contexto (Glue ou local), devolvem o caminho de
cada camada — `s3://<bucket>/...` no Glue, `<output_dir>/...` no local —
com normalização (os.path.join, sem barra duplicada, trailing slash
controlado). Espelham os prefixos S3 exigidos pela Parte B:

- raw:              `s3://<bucket>/raw/`            → `<output>/raw/`
- silver:           `s3://<bucket>/silver/`         → `<output>/silver/`
- quarentena:       `s3://<bucket>/silver/quarentena/`
- gold (tabela):    `s3://<bucket>/gold/<tabela>/`

Nota: no modo local a saída é espelhada sob `<output_dir>/` (silver/,
gold/), enquanto a entrada fica em `--input` (ver `context.py`).
"""

from __future__ import annotations

import os
from posixpath import join as pjoin


def _normaliza(*partes: str) -> str:
    """ Junta partes de caminho sem duplicar barras e sem barra final.

    Aceita tanto caminhos de disco quanto URIs `s3://bucket/prefixo`
    (nestes, o host não é 'achatado': o dobro de barras após o esquema
    é preservado).
    """
    caminho = "/".join(p.strip("/") for p in partes if p)
    if partes and partes[0].startswith("s3://"):
        bucket = partes[0].split("://", 1)[1].strip("/")
        resto = [p.strip("/") for p in partes[1:] if p]
        caminho = "/".join([bucket] + resto)
        return f"s3://{caminho}/"
    return pjoin(*[p for p in partes if p]) + "/"


def raw(ctx) -> str:
    """Caminho da camada raw: prefixo S3 no Glue, input_dir no local."""
    return _normaliza(ctx.raw_prefix)


def silver(ctx) -> str:
    """Caminho da camada silver."""
    return _normaliza(ctx.output_prefix, "silver")


def quarentena(ctx) -> str:
    """Caminho da quarentena (silver/quarentena)."""
    return _normaliza(ctx.output_prefix, "silver", "quarentena")


def gold(ctx, tabela: str | None = None) -> str:
    """Caminho da camada gold (ou de uma tabela específica)."""
    if tabela:
        return _normaliza(ctx.output_prefix, "gold", tabela)
    return _normaliza(ctx.output_prefix, "gold")


def caminho_tabela_gold(ctx, nome_tabela: str) -> str:
    """Helper: subdiretório próprio de uma tabela gold (com barra final)."""
    return gold(ctx, nome_tabela)


def arquivo_raw(ctx, nome_arquivo: str) -> str:
    """Caminho de um arquivo dentro da camada raw (ex.: events.jsonl)."""
    base = raw(ctx).rstrip("/")
    if base.startswith("s3://"):
        return f"{base}/{nome_arquivo}"
    return os.path.join(base, nome_arquivo)
