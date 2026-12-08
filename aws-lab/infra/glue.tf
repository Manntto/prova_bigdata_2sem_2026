# glue.tf — Glue Job (ETL raw → silver → gold) e Crawler da gold.
#
# Nenhum recurso aws_iam_* é criado (Req. 1.7): a LabRole é referenciada
# por ARN (var.arn_labrole) tanto no job quanto no crawler.
#
# Caminhos S3 usam var.nome_bucket porque o recurso awscc_s3_bucket (do
# provider CloudFormation) referencia o bucket pelo nome exato que
# criamos — os atributos de id/arn do awscc não seguem o mesmo formato do
# provider nativo. O bucket em si é criado no main.tf
# (awscc_s3_bucket.this, bucket_name = var.nome_bucket).

resource "aws_glue_job" "this" {
  name        = "mercado-etl"
  role_arn    = var.arn_labrole
  description = "ETL MercadoFacil: raw (JSONL/JSON) -> silver validada + quarentena -> gold (receita_por_categoria, metricas_por_event_type)."
  max_retries = 0
  timeout     = 60

  # Por que Glue 4.0?
  #   Glue 4.0 é a versão de runtime alinhada ao Spark 3.5 usado localmente
  #   no container (pyspark 3.5.1), mantendo o mesmo job.py executável nos
  #   dois ambientes (design, "Detecção de contexto"). A versão do Python
  #   (3) é declarada dentro do bloco command.
  glue_version = "4.0"

  # Por que G.1X x2 (2 DPU)? Ponto de partida de MENOR CUSTO para o
  # volume do Lab: 5M de eventos em JSONL ficam na casa de centenas de
  # MB — bem abaixo do que uma DPU processa em minutos. G.1X (1 DPU,
  # 4 vCPU/16 GB por worker) é o worker mais barato que suporta Glue 4.0;
  # 2 workers é o mínimo prático (driver + executor). O dimensionamento
  # final é A MEDIR na sessão do Lab e será registrado em nuvem.md
  # (design, decisão-chave 3) — se o run com 5M passar do timeout de 60
  # min, subimos para G.2.X/mais workers na próxima iteração.
  worker_type       = "G.1X"
  number_of_workers = 2

  command {
    name            = "glueetl"
    script_location = "s3://${var.nome_bucket}/scripts/job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--enable-continuous-cloudwatch-log" = "true"
    "--RAW_PREFIX"                       = "s3://${var.nome_bucket}/raw"
    "--OUTPUT_PREFIX"                    = "s3://${var.nome_bucket}"
    # TempDir no próprio bucket do Lab: o Glue grava arquivos temporários
    # do Spark em S3; apontar para o bucket do pipeline evita qualquer
    # dependência de buckets de terceiros.
    "--TempDir" = "s3://${var.nome_bucket}/temp/"
    # O Glue só baixa o script principal (job.py). Os módulos irmãos
    # (context, io_paths, transforms, validation) vão num zip na raiz,
    # gerado por aws-lab/scripts/package_job.sh.
    "--extra-py-files" = "s3://${var.nome_bucket}/scripts/job_modules.zip"
  }

  tags = {
    Pipeline = "bigdata"
    Parte    = "B"
  }
}

# O Glue Crawler valida que o alvo S3 existe ("Unable to validate s3 target
# ... Not Found") e a gold/ só é criada depois da primeira execução do job.
# Este objeto vazio "gold/" garante o prefixo. aws_s3_object só usa
# PutObject/HeadObject (não chama as APIs que a SCP do Lab nega).
resource "aws_s3_object" "gold_prefix" {
  bucket     = var.nome_bucket
  key        = "gold/"
  content    = ""
  depends_on = [awscc_s3_bucket.this]
}

resource "aws_glue_crawler" "gold" {
  depends_on = [aws_s3_object.gold_prefix]

  name          = "mercado-gold-crawler"
  role          = var.arn_labrole
  database_name = var.nome_database
  description   = "Crawler da camada gold: registra receita_por_categoria e metricas_por_event_type no Data Catalog para o Athena."

  # Alvos: um por tabela da camada gold (subdiretórios de gold/).
  # MEDIDO no Learner Lab: com um único alvo s3://<bucket>/gold/ o crawler
  # juntou as duas pastas numa só tabela "gold" (colunas misturadas e
  # partition_0), mesmo com schemas diferentes. Com um alvo por pasta, cada
  # tabela recebe o nome da própria pasta (receita_por_categoria e
  # metricas_por_event_type).
  s3_target {
    path = "s3://${var.nome_bucket}/gold/receita_por_categoria/"
  }
  s3_target {
    path = "s3://${var.nome_bucket}/gold/metricas_por_event_type/"
  }

  # Agendamento MANUAL por padrão (sem schedule): o crawler é disparado
  # por aws-lab/scripts/crawl_and_query.sh SOMENTE depois que o job
  # confirma SUCCEEDED e os 2 prefixos gold existem (design, Req. 4.4).
  # Recrawl incremental quando o crawler voltar a rodar sobre prefixos
  # já catalogados (evita recriar tabelas a cada execução).
  recrawl_policy {
    recrawl_behavior = "CRAWL_EVERYTHING"
  }

  tags = {
    Pipeline = "bigdata"
    Parte    = "B"
  }
}
