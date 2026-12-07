# versions.tf — providers e configuração base do Terraform.
#
# Por que aws 5.31.0?
#   Versão fixada (pin) do provider AWS, exigida pela Req. 1.1 do spec e
#   compatível com o Learner Lab. Fixar a versão garante recriabilidade
#   do pipeline: o mesmo código produz o mesmo plano em qualquer máquina.
#
# Por que hashicorp/awscc 1.9.0?
#   O recurso nativo `aws_s3_bucket` faz chamadas de metadados
#   (s3:GetAccelerateConfiguration, leitura de Object Lock) que a SCP do
#   Learner Lab nega com AccessDenied, mesmo com a LabRole. O provider
#   `awscc` (CloudControl/CloudFormation) cria o bucket via a API
#   `CreateBucket` sem essas chamadas extras, permitindo criar o bucket
#   com `awscc_s3_bucket` (usado no main.tf) e aplicar o Block Public
#   Access já no momento da criação (Req. 1.2/1.3). Detalhes no
#   aws-lab/nuvem.md e docs/DECISOES.md.

terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "5.31.0"
    }
    awscc = {
      source  = "hashicorp/awscc"
      version = "1.9.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

provider "awscc" {
  region = var.aws_region
}
