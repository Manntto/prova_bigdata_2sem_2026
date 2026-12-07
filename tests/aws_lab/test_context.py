"""Testes unitários do contexto de execução e do mapeamento de camadas.

Tarefa 3.1 do spec aws-bigdata-pipeline (design.md §Detecção de contexto).
Sem `awsglue` instalado, `detectar_contexto()` deve retornar um
ContextoLocal com `--input`/`--output` parseados; `io_paths` deve mapear
as camadas sob `<output>/silver/` etc., espelhando os prefixos S3.
"""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "aws-lab"))

from job import context, io_paths  # noqa: E402


# ---------------------------------------------------------------------------
# detectar_contexto: modo local (awsglue ausente)
# ---------------------------------------------------------------------------


def test_detectar_contexto_local_sem_awsglue(monkeypatch):
    """Sem awsglue, argv com --input/--output retorna ContextoLocal."""
    monkeypatch.setattr(sys, "argv", ["job.py", "--input", "/tmp/in", "--output", "/tmp/out"])
    ctx = context.detectar_contexto()
    assert ctx.is_glue is False
    assert ctx.input_dir == "/tmp/in"
    assert ctx.output_dir == "/tmp/out"
    assert ctx.raw_prefix == "/tmp/in"
    assert ctx.output_prefix == "/tmp/out"


def test_detectar_contexto_local_argv_explicito():
    """Passando argv explícito (sem tocar em sys.argv)."""
    ctx = context.detectar_contexto(["--input", "data/amostra", "--output", "out_dir"])
    assert ctx.is_glue is False
    assert ctx.input_dir == "data/amostra"
    assert ctx.output_dir == "out_dir"


def test_contexto_local_falta_argumento(monkeypatch, capsys):
    """Ausência de --input/--output → erro de uso (exit != 0 no job)."""
    import pytest

    monkeypatch.setattr(sys, "argv", ["job.py"])
    with pytest.raises(SystemExit) as exc:
        context.detectar_contexto()
    assert exc.value.code != 0


# ---------------------------------------------------------------------------
# io_paths: mapeamento de camadas no modo local
# ---------------------------------------------------------------------------


def test_io_paths_camadas_locais():
    ctx = context.detectar_contexto(["--input", "/tmp/raw", "--output", "/tmp/out"])
    assert io_paths.raw(ctx) == "/tmp/raw/"
    assert io_paths.silver(ctx) == "/tmp/out/silver/"
    assert io_paths.quarentena(ctx) == "/tmp/out/silver/quarentena/"
    assert io_paths.gold(ctx) == "/tmp/out/gold/"
    assert io_paths.caminho_tabela_gold(ctx, "receita_por_categoria") == (
        "/tmp/out/gold/receita_por_categoria/"
    )
    assert io_paths.caminho_tabela_gold(ctx, "metricas_por_event_type") == (
        "/tmp/out/gold/metricas_por_event_type/"
    )


def test_io_paths_normaliza_trailing_slash():
    ctx = context.detectar_contexto(["--input", "/tmp/raw/", "--output", "/tmp/out/"])
    assert io_paths.silver(ctx) == "/tmp/out/silver/"
    assert io_paths.gold(ctx) == "/tmp/out/gold/"


def test_io_paths_arquivo_raw_local():
    ctx = context.detectar_contexto(["--input", "/tmp/raw", "--output", "/tmp/out"])
    assert io_paths.arquivo_raw(ctx, "events.jsonl") == "/tmp/raw/events.jsonl"
    assert io_paths.arquivo_raw(ctx, "products.json") == "/tmp/raw/products.json"


# ---------------------------------------------------------------------------
# io_paths: mapeamento no modo Glue (contexto simulado, sem awsglue)
# ---------------------------------------------------------------------------


class _CtxGlueFake:
    """Simula ContextoGlue sem precisar do runtime awsglue."""

    is_glue = True

    def __init__(self):
        self.raw_prefix = "s3://bucket-mercado/raw"
        self.output_prefix = "s3://bucket-mercado"
        self.input_dir = self.raw_prefix
        self.output_dir = self.output_prefix


def test_io_paths_camadas_glue():
    ctx = _CtxGlueFake()
    assert io_paths.raw(ctx) == "s3://bucket-mercado/raw/"
    assert io_paths.silver(ctx) == "s3://bucket-mercado/silver/"
    assert io_paths.quarentena(ctx) == "s3://bucket-mercado/silver/quarentena/"
    assert io_paths.caminho_tabela_gold(ctx, "receita_por_categoria") == (
        "s3://bucket-mercado/gold/receita_por_categoria/"
    )
    assert io_paths.arquivo_raw(ctx, "events.jsonl") == (
        "s3://bucket-mercado/raw/events.jsonl"
    )


def test_io_paths_glue_tabelas_distintas():
    """Gravação de uma tabela não compartilha diretório com a outra (Req 4.1)."""
    ctx = _CtxGlueFake()
    t1 = io_paths.caminho_tabela_gold(ctx, "receita_por_categoria")
    t2 = io_paths.caminho_tabela_gold(ctx, "metricas_por_event_type")
    assert t1 != t2
    assert not t1.startswith(t2) and not t2.startswith(t1)
