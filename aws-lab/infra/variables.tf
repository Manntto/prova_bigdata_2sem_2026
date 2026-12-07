# variables.tf — variáveis do pipeline.
#
# Obrigatórias (sem default): arn_labrole e nome_bucket (Req. 1.5).
# Opcionais: aws_region (default us-east-1, Req. 1.1) e nome_database.
# Nenhum segredo é hardcoded: ARN e nome do bucket são fornecidos via
# terraform.tfvars (coberto pelo aws-lab/.gitignore; exemplo sem valores
# reais em terraform.tfvars.example).

variable "arn_labrole" {
  description = "ARN da LabRole do Learner Lab (usada pelo Glue Job e Crawler)."
  type        = string

  validation {
    condition = can(
      regex(
        "^arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@\\-_/-]+$",
        var.arn_labrole
      )
    )
    error_message = "arn_labrole deve ser um ARN de role IAM válido, no formato arn:aws:iam::<conta>:role/<nome>."
  }
}

variable "nome_bucket" {
  description = "Nome do bucket S3 do pipeline (privado, com Block Public Access)."
  type        = string

  validation {
    condition = can(
      regex(
        "^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$",
        var.nome_bucket
      )
    )
    error_message = "nome_bucket deve ser um nome de bucket S3 válido: minúsculas, 3 a 63 caracteres, apenas letras minúsculas, números, pontos e hífens."
  }
}

variable "aws_region" {
  description = "Região AWS padrão de todos os recursos (Learner Lab)."
  type        = string
  default     = "us-east-1"
}

variable "nome_database" {
  description = "Nome do database no Glue Data Catalog (tabelas da gold)."
  type        = string
  default     = "bigdata_db"
}
