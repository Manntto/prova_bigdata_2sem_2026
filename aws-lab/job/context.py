"""Detecção de contexto de execução: Glue (AWS) vs local (disco).

Estratégia (design.md §Job PySpark): o módulo `awsglue` só existe no
runtime do AWS Glue. Se importável, resolvemos os argumentos do job via
`getResolvedOptions` (`JOB_NAME`, `RAW_PREFIX`, `OUTPUT_PREFIX`); em caso
de `ImportError`, assumimos modo local com argparse `--input`/`--output`.

Ambos os contextos expõem a mesma interface:
- `is_glue: bool`
- `raw_prefix: str`        — prefixo S3 da camada raw (Glue) ou diretório
                             de entrada local (`input_dir` é alias)
- `output_prefix: str`      — prefixo S3 de saída (Glue) ou diretório base
                             local (`output_dir` é alias)
- `spark_session()`        — SparkSession (GlueContext no Glue;
                             `local[*]` offline-friendly no local)
"""

from __future__ import annotations

import sys


class ContextoGlue:
    """Contexto de execução dentro do AWS Glue (runtime awsglue)."""

    def __init__(self, args: dict):
        self.is_glue = True
        self.job_name = args.get("JOB_NAME", "mercado-etl")
        self.raw_prefix = args.get("RAW_PREFIX", "")
        self.output_prefix = args.get("OUTPUT_PREFIX", "")
        self._args = args
        self.args = args
        self.glue_context = None

    @property
    def input_dir(self) -> str:
        """Alias local do raw_prefix (não usado no Glue, mantém interface)."""
        return self.raw_prefix

    @property
    def output_dir(self) -> str:
        return self.output_prefix

    def spark_session(self):
        """SparkSession do runtime Glue, via GlueContext."""
        from awsglue.context import GlueContext
        from pyspark.context import SparkContext

        self.glue_context = GlueContext(SparkContext.getOrCreate())
        return self.glue_context.spark_session

    def __repr__(self) -> str:  # pragma: no cover
        return (
            f"ContextoGlue(job_name={self.job_name!r}, "
            f"raw_prefix={self.raw_prefix!r}, "
            f"output_prefix={self.output_prefix!r})"
        )


class ContextoLocal:
    """Contexto de execução local (container Docker / máquina do dev)."""

    def __init__(self, argv=None):
        import argparse

        parser = argparse.ArgumentParser(
            prog="job.py",
            description="Job PySpark raw→silver→gold (modo local)",
        )
        parser.add_argument(
            "--input",
            required=True,
            help="diretório de entrada (raw): events.jsonl, products.json",
        )
        parser.add_argument(
            "--output",
            required=True,
            help="diretório base de saída (silver/, gold/)",
        )
        ns = parser.parse_args(argv if argv is not None else sys.argv[1:])

        self.is_glue = False
        self.input_dir = ns.input
        self.output_dir = ns.output

    @property
    def raw_prefix(self) -> str:
        """Alias: no local, o 'prefixo raw' é o diretório de entrada."""
        return self.input_dir

    @property
    def output_prefix(self) -> str:
        return self.output_dir

    def spark_session(self):
        """SparkSession local[*] com configs offline-friendly.

        `spark.ui.enabled=false` evita abrir a UI; `spark.driver.host=127.0.0.1`
        evita resolução de hostname que falha em redes restritas do container.
        """
        from pyspark.sql import SparkSession

        return (
            SparkSession.builder.appName("mercado-etl-local")
            .master("local[*]")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

    def __repr__(self) -> str:
        return (
            f"ContextoLocal(input_dir={self.input_dir!r}, "
            f"output_dir={self.output_dir!r})"
        )


def detectar_contexto(argv=None):
    """Retorna ContextoGlue (se awsglue disponível) ou ContextoLocal.

    No Glue, resolve `JOB_NAME`, `RAW_PREFIX`, `OUTPUT_PREFIX` (e
    `input`/`output` quando passados) via `getResolvedOptions`. Fora do
    Glue, parse de `--input`/`--output` por argparse.
    """
    try:
        from awsglue.utils import getResolvedOptions  # noqa: F401
    except ImportError:
        return ContextoLocal(argv)

    # Só JOB_NAME/RAW_PREFIX/OUTPUT_PREFIX são obrigatórios no Glue;
    # getResolvedOptions falha se pedirmos um argumento ausente do argv.
    obrigatorios = ["JOB_NAME", "RAW_PREFIX", "OUTPUT_PREFIX"]
    opcionais = [n for n in ("input", "output") if f"--{n}" in sys.argv]
    args = getResolvedOptions(sys.argv, obrigatorios + opcionais)
    # `input`/`output` (se fornecidos) sobrescrevem os prefixos, permitindo
    # apontar o job Glue para outros prefixos S3.
    if args.get("input"):
        args["RAW_PREFIX"] = args["input"]
    if args.get("output"):
        args["OUTPUT_PREFIX"] = args["output"]
    return ContextoGlue(args)
