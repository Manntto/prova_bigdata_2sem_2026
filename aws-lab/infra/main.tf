# main.tf — bucket S3 (privado) e database do Glue Data Catalog.
#
# Por que awscc_s3_bucket e não o nativo aws_s3_bucket (SCP do Lab)?
#   O recurso nativo `aws_s3_bucket` do provider AWS executa, durante o
#   create/read, chamadas de metadados (s3:GetAccelerateConfiguration e
#   leitura de Object Lock) que a SCP do Learner Lab nega com AccessDenied,
#   mesmo usando a LabRole. O provider `hashicorp/awscc` cria o bucket
#   pela API CloudControl (`CreateBucket` do S3) sem essas chamadas
#   extras, sendo a única alternativa recriável pelo Terraform no Lab.
#   O Block Public Access é aplicado embutido no próprio recurso
#   (PublicAccessBlockConfiguration do tipo AWS::S3::Bucket), garantindo
#   as 4 flags ativas no momento da criação (Req. 1.2/1.3).
#
# Nenhum recurso IAM é criado (Req. 1.7): a LabRole é usada por ARN
# (var.arn_labrole) pelo Glue Job e pelo Crawler, sem attach de policies.

resource "awscc_s3_bucket" "this" {
  bucket_name = var.nome_bucket

  # Block Public Access total, aplicado no momento da criação (Req. 1.3).
  public_access_block_configuration = {
    block_public_acls       = true
    block_public_policy     = true
    ignore_public_acls      = true
    restrict_public_buckets = true
  }

  # Versionamento habilitado (proteção contra sobrescrita acidental).
  versioning_configuration = {
    status = "Enabled"
  }
}

# Database do Glue Data Catalog onde o crawler registra as tabelas da
# gold (receita_por_categoria, metricas_por_event_type). Usado como
# fonte do Athena.
resource "aws_glue_catalog_database" "this" {
  name = var.nome_database
}
