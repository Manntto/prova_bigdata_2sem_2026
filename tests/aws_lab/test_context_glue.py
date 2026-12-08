"""Testes do contexto Glue com módulos `awsglue` falsos.

O fake de getResolvedOptions replica o comportamento real: levanta erro
se um argumento pedido não estiver em argv.
"""
from __future__ import annotations

import sys
import types

import pytest

ARGV_GLUE = [
    "job.py", "--JOB_NAME", "mercado-etl",
    "--RAW_PREFIX", "s3://b/raw", "--OUTPUT_PREFIX", "s3://b",
]


def _get_resolved_options(argv, nomes):
    resolvido = {}
    for n in nomes:
        flag = f"--{n}"
        if flag not in argv or argv.index(flag) + 1 >= len(argv):
            raise RuntimeError(f"the following arguments are required: {flag}")
        resolvido[n] = argv[argv.index(flag) + 1]
    return resolvido


@pytest.fixture
def awsglue_falso(monkeypatch):
    class GlueContext:
        def __init__(self, sc):
            self.sc = sc
            self.spark_session = object()

    class Job:
        def __init__(self, glue_context):
            self.glue_context = glue_context
            self.inicializado = None

        def init(self, nome, args):
            self.inicializado = (nome, args)

        def commit(self):
            pass

    pkg = types.ModuleType("awsglue")
    utils = types.ModuleType("awsglue.utils")
    utils.getResolvedOptions = _get_resolved_options
    ctxmod = types.ModuleType("awsglue.context")
    ctxmod.GlueContext = GlueContext
    jobmod = types.ModuleType("awsglue.job")
    jobmod.Job = Job
    pkg.utils, pkg.context, pkg.job = utils, ctxmod, jobmod
    for nome, mod in (
        ("awsglue", pkg), ("awsglue.utils", utils),
        ("awsglue.context", ctxmod), ("awsglue.job", jobmod),
    ):
        monkeypatch.setitem(sys.modules, nome, mod)
    return Job


def test_argv_glue_sem_input_output(monkeypatch, awsglue_falso):
    from job.context import ContextoGlue, detectar_contexto

    monkeypatch.setattr(sys, "argv", ARGV_GLUE)
    ctx = detectar_contexto()
    assert isinstance(ctx, ContextoGlue)
    assert ctx.is_glue
    assert ctx.raw_prefix == "s3://b/raw"
    assert ctx.output_prefix == "s3://b"


def test_argv_glue_com_input_output(monkeypatch, awsglue_falso):
    from job.context import ContextoGlue, detectar_contexto

    monkeypatch.setattr(
        sys, "argv", ARGV_GLUE + ["--input", "s3://b/outro", "--output", "s3://b2"]
    )
    ctx = detectar_contexto()
    assert isinstance(ctx, ContextoGlue)
    assert ctx.raw_prefix == "s3://b/outro"
    assert ctx.output_prefix == "s3://b2"


def test_spark_session_e_job_via_glue_context(monkeypatch, awsglue_falso):
    from job.context import detectar_contexto

    pyspark_ctx = types.ModuleType("pyspark.context")

    class SparkContext:
        @staticmethod
        def getOrCreate():
            return "sc"

    pyspark_ctx.SparkContext = SparkContext
    monkeypatch.setitem(sys.modules, "pyspark.context", pyspark_ctx)
    monkeypatch.setattr(sys, "argv", ARGV_GLUE)
    ctx = detectar_contexto()
    assert ctx.spark_session() is ctx.glue_context.spark_session
    assert ctx.glue_context.sc == "sc"
    job = awsglue_falso(ctx.glue_context)
    job.init(ctx.args["JOB_NAME"], ctx.args)
    assert job.inicializado[0] == "mercado-etl"


def test_io_paths_no_contexto_glue(monkeypatch, awsglue_falso):
    from job import io_paths
    from job.context import detectar_contexto

    monkeypatch.setattr(sys, "argv", ARGV_GLUE)
    ctx = detectar_contexto()
    assert io_paths.silver(ctx) == "s3://b/silver/"
    assert io_paths.quarentena(ctx) == "s3://b/silver/quarentena/"
    assert io_paths.caminho_tabela_gold(ctx, "receita_por_categoria") == "s3://b/gold/receita_por_categoria/"
    assert io_paths.caminho_tabela_gold(ctx, "metricas_por_event_type") == "s3://b/gold/metricas_por_event_type/"
