"""Entrypoint único do pipeline raw → silver → gold.

Funciona como script do AWS Glue (runtime `awsglue`) e como script local:

    # local
    python aws-lab/job/job.py --input data/amostra --output /tmp/job_out

    # Glue (passado como --script-location; argumentos via default_arguments)
    # JOB_NAME, RAW_PREFIX, OUTPUT_PREFIX resolvidos por getResolvedOptions

Responsabilidades (design.md §Job PySpark):
1. Detectar contexto (Glue vs local) via context.detectar_contexto().
2. Inicializar SparkSession.
3. Ler events.jsonl (JSONL) e products.json (array JSON) da camada raw;
   qualquer falha de leitura → stderr + exit 1, zero writes.
4. Validar eventos → df_silver, df_quarentena, contagens (validation.validar).
5. Gravar silver e quarentena em Parquet (overwrite); falha → stderr + exit 1.
6. Calcular e gravar as 2 tabelas gold (transforms); falha → stderr + exit 1
   (silver preservada).
7. No modo local: gravar receita_por_categoria.csv consolidado.
8. No modo Glue: chamar job.commit() antes de encerrar.
9. Log final + exit 0.
"""

from __future__ import annotations

import os
import sys
import traceback

# ---------------------------------------------------------------------------
# Importações internas (relativas ao pacote job/) — funcionam quando o
# arquivo é executado como `python aws-lab/job/job.py` (sys.path inclui
# o diretório pai do script) ou como módulo `job.job`.
# ---------------------------------------------------------------------------

# Garantir que o diretório do script esteja no sys.path para importações
# relativas funcionarem tanto em modo script quanto em modo Glue.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from context import detectar_contexto        # noqa: E402
from io_paths import arquivo_raw, caminho_tabela_gold, quarentena, silver  # noqa: E402
from transforms import consolidar_csv, metricas_por_event_type, receita_por_categoria  # noqa: E402
from validation import validar               # noqa: E402


# ---------------------------------------------------------------------------
# Helpers de log e saída de erro
# ---------------------------------------------------------------------------


def _log(msg: str) -> None:
    """Imprime mensagem prefixada '[job]' no stdout."""
    print(f"[job] {msg}", flush=True)


def _erro(msg: str) -> None:
    """Imprime mensagem de erro prefixada '[job]' no stderr."""
    print(f"[job] ERRO {msg}", file=sys.stderr, flush=True)


# ---------------------------------------------------------------------------
# Função principal
# ---------------------------------------------------------------------------


def main() -> None:
    # 1. Contexto de execução
    ctx = detectar_contexto()

    # 2. SparkSession
    spark = ctx.spark_session()

    # ---- Modo Glue: inicializar objeto Job para bookmarks / commit --------
    glue_job = None
    if ctx.is_glue:
        try:
            from awsglue.job import Job
            from awsglue.utils import getResolvedOptions

            glue_job = Job(spark._jvm.com.amazonaws.services.glue.GlueContext(  # type: ignore[attr-defined]
                spark.sparkContext._jvm  # type: ignore[attr-defined]
            ))
            args = getResolvedOptions(sys.argv, ["JOB_NAME"])
            glue_job.init(args["JOB_NAME"], args)
        except Exception:
            # Se a inicialização do Job Glue falhar por alguma razão,
            # continuamos sem commit (não crítico para a lógica).
            glue_job = None

    # 3. Leitura raw --------------------------------------------------------
    caminho_events = arquivo_raw(ctx, "events.jsonl")
    caminho_products = arquivo_raw(ctx, "products.json")

    try:
        df_events = spark.read.option("multiline", "false").json(caminho_events)
        # Força a materialização do schema para detectar erros de leitura
        # (arquivo inexistente, JSON malformado, etc.) já aqui.
        _ = df_events.schema
    except Exception as exc:
        _erro(f"ao ler {caminho_events}: {exc}")
        sys.exit(1)

    try:
        df_products = spark.read.option("multiline", "true").json(caminho_products)
        _ = df_products.schema
    except Exception as exc:
        _erro(f"ao ler {caminho_products}: {exc}")
        sys.exit(1)

    # Verificar que os arquivos não estão vazios / inacessíveis:
    # uma leitura com arquivo ausente no Spark local não lança exceção na
    # criação do DataFrame — só ao acionar uma action. Fazemos um count
    # defensivo aqui (após validação) para garantir que o I/O seja
    # verificado antes de qualquer escrita.
    try:
        n_events = df_events.count()
    except Exception as exc:
        _erro(f"ao ler {caminho_events}: {exc}")
        sys.exit(1)

    try:
        _ = df_products.count()
    except Exception as exc:
        _erro(f"ao ler {caminho_products}: {exc}")
        sys.exit(1)

    # 4. Validação silver ---------------------------------------------------
    try:
        df_silver, df_quarentena, cont = validar(df_events)
    except Exception as exc:
        _erro(f"na validação silver: {exc}")
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    # 5. Log de contagens ---------------------------------------------------
    _log(
        f"lidos={cont.lidos} aprovados={cont.aprovados} rejeitados={cont.rejeitados}"
    )

    # 6. Escrita silver e quarentena (overwrite) ----------------------------
    caminho_silver = silver(ctx)
    caminho_quarentena = quarentena(ctx)

    try:
        df_silver.write.mode("overwrite").parquet(caminho_silver)
    except Exception as exc:
        _erro(f"ao gravar silver em {caminho_silver}: {exc}")
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    try:
        df_quarentena.write.mode("overwrite").parquet(caminho_quarentena)
    except Exception as exc:
        _erro(f"ao gravar quarentena em {caminho_quarentena}: {exc}")
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    # 7. Transformações gold (somente após silver gravada com sucesso) ------
    try:
        df_receita = receita_por_categoria(df_silver, df_products)
    except Exception as exc:
        _erro(f"no cálculo de receita_por_categoria: {exc}")
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    try:
        df_metricas = metricas_por_event_type(df_silver)
    except Exception as exc:
        _erro(f"no cálculo de metricas_por_event_type: {exc}")
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    caminho_receita = caminho_tabela_gold(ctx, "receita_por_categoria")
    caminho_metricas = caminho_tabela_gold(ctx, "metricas_por_event_type")

    try:
        df_receita.write.mode("overwrite").parquet(caminho_receita)
    except Exception as exc:
        _erro(f"ao gravar gold/receita_por_categoria em {caminho_receita}: {exc}")
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    try:
        df_metricas.write.mode("overwrite").parquet(caminho_metricas)
    except Exception as exc:
        _erro(f"ao gravar gold/metricas_por_event_type em {caminho_metricas}: {exc}")
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    # 8. Modo local: CSV consolidado de receita_por_categoria ---------------
    if not ctx.is_glue:
        caminho_csv = os.path.join(ctx.output_dir, "receita_por_categoria.csv")
        try:
            consolidar_csv(df_receita, caminho_csv)
            _log(f"CSV consolidado gravado em {caminho_csv}")
        except Exception as exc:
            _erro(f"ao gravar CSV em {caminho_csv}: {exc}")
            traceback.print_exc(file=sys.stderr)
            sys.exit(1)

    # 9. Commit Glue (somente no Glue) -------------------------------------
    if ctx.is_glue and glue_job is not None:
        try:
            glue_job.commit()
        except Exception as exc:
            # commit não crítico para a correção dos dados; loga mas não falha.
            _erro(f"no glue_job.commit(): {exc}")

    # 10. Concluído ---------------------------------------------------------
    _log("CONCLUÍDO")
    sys.exit(0)


if __name__ == "__main__":
    main()
