# outputs.tf — valores exportados após o apply (Req. 1.5/1.6).
#
# Outputs mínimos para operar o pipeline na sessão do Lab:
# nome do bucket (ingestão raw e prefixos s3://), ARN da LabRole
# (job/crawler já consomem via var.arn_labrole), database do Glue,
# nome do job (usado por run_glue.sh) e do crawler (crawl_and_query.sh).

output "bucket_name" {
  description = "Nome do bucket S3 do pipeline (awscc_s3_bucket.this)."
  value       = awscc_s3_bucket.this.bucket_name
}

output "labrole_arn" {
  description = "ARN da LabRole usada pelo Glue Job e pelo Crawler."
  value       = var.arn_labrole
}

output "glue_database_name" {
  description = "Nome do database no Glue Data Catalog (tabelas da gold)."
  value       = aws_glue_catalog_database.this.name
}

output "glue_job_name" {
  description = "Nome do Glue Job mercado-etl (raw -> silver -> gold)."
  value       = aws_glue_job.this.name
}

output "crawler_name" {
  description = "Nome do Glue Crawler que registra as tabelas da gold."
  value       = aws_glue_crawler.gold.name
}
