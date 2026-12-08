# Planejamento do projeto: plataforma de dados da MercadoFacil

## Nota sobre o momento deste documento

O enunciado pede que este planejamento seja escrito **antes** da implementação. **Isso não aconteceu.** Este arquivo foi escrito em **2026-12-07, por volta das 20:15 (-0300)**, depois de quase todo o código existir. No momento da escrita, o último commit do repositório era `eb9d941` (2026-12-07 20:08), que liga os 11 estágios no `run.sh`. Este documento entra num commit posterior a ele.

O que o histórico git mostra:

- O único artefato de planejamento anterior ao código é o **roteiro de execução e estudo**, `docs/ROTEIRO.md`, commit `8b8441d` (2026-12-07 19:31:41). Ele é a versão inicial do plano em etapas, e este documento o detalha e o corrige.
- Esse roteiro foi commitado apenas cerca de 20 segundos antes do `Dockerfile` e do `run.sh` (`cb46ce0`, 19:32:04) e dos demais artefatos de código. Portanto não houve um intervalo real entre planejar e implementar.
- Todos os commits de implementação (`cb46ce0` até `eb9d941`) são do mesmo dia, 2026-12-07, entre 19:32 e 20:08. Os estágios Python foram commitados em sequência, num intervalo de poucos minutos.

Por isso as seções abaixo descrevem o projeto **como ele existe**, e o cronograma registra o que o git comprova. O desenho foi gerado depois da implementação e reflete o código atual.

## Problema de negócio

A **MercadoFacil** é um marketplace de e-commerce. Ela coleta quatro tipos de dados:

- **eventos de navegação e compra** (`view`, `add_to_cart`, `purchase`);
- **catálogo de produtos** (categoria, marca, preço, título);
- **reviews** com nota de 1 a 5 e texto livre;
- **features para ML**, uma linha por evento, com o rótulo `converteu`.

A empresa precisa responder, de forma repetível e auditável:

1. Quais categorias geram mais receita, e que fatia cada uma representa.
2. Quanto cada usuário comprador gerou de receita.
3. Se é possível prever a conversão de um evento em compra a partir de preço e perfil de usuário.
4. Qual o sentimento dos reviews.
5. Como fazer isso em escala (5 milhões de eventos), com dados validados, e como disponibilizar o resultado para consulta (API local e Athena na nuvem).

O volume cresce a ponto de o processamento num único processo ser insuficiente. Daí a divisão em duas partes: estágios locais sobre a amostra (correção automática) e um pipeline em nuvem sobre o dataset em escala.

## Objetivos

Cada objetivo tem uma meta verificável. A coluna "Situação" reflete o que posso afirmar com base no repositório em 2026-12-07 e no que **não** verifiquei ao escrever este documento.

| # | Objetivo | Meta verificável | Situação |
|---|---|---|---|
| O1 | Executar os 11 estágios pela interface `./run.sh <estagio> --input --output` | 11 de 11 estágios com código de saída 0 sobre `data/amostra/`, dentro do container, sem rede | Código existe e está ligado no `run.sh` (`eb9d941`). **Não reexecutei os 11 estágios no container ao escrever este documento.** |
| O2 | Respeitar o formato de saída do enunciado | Cabeçalhos exatos, ordenação definida, 2 casas decimais em 100% dos valores monetários e percentuais, saída em arquivo único (zero diretórios `part-*`) | Pendente de checagem final (etapa 8 do roteiro) |
| O3 | Garantir o round-trip do catálogo | `parse(print(parse(x))) == parse(x)` verificado por teste com Hypothesis | Teste em `tests/test_nosql_roundtrip.py` (commit `d973b3d`). Não reexecutado agora. |
| O4 | Subir a API local | `/health` responde em até 30 s; 5 endpoints do contrato; 404 e 405 com `{"erro": ...}` | Implementada (`767ac60`). Falta `docs/api.md` e teste de API próprio. |
| O5 | Terraform válido para o Learner Lab | `terraform fmt -check` e `validate` sem erro; `plan` sem erro; 0 recursos `aws_iam_*`; providers `aws` 5.31.0 e `awscc` 1.9.0; 3 ou mais `output`s | Código em `aws-lab/infra/`. `fmt` e `validate` rodados; `plan` rodado no Lab em 2026-12-07: 4 recursos a criar, 0 `aws_iam_*`. O `apply` criou o bucket awscc em 27 s, após duas correções (`nuvem.md` §5.5 e §5.6). |
| O6 | Job ETL com regras de qualidade | Invariante `lidos = aprovados + rejeitados` por lote; 5 regras (R1 a R5) com motivo na quarentena; 2 tabelas gold (`receita_por_categoria`, `metricas_por_event_type`) | Implementado em `aws-lab/job/`, com testes em `tests/aws_lab/` (propriedades P1 a P4 e smoke). |
| O7 | Rodar o job localmente | Execução sobre volume pequeno, com `receita_por_categoria` igual à saída do estágio `sql` | Script `aws-lab/scripts/run_local.sh` existe. **Resultado da comparação local não registrado aqui.** Na AWS, a receita por categoria do Athena casou com a saída do estágio `sql` local na escala (diferença máxima 0,0000). |
| O8 | Executar na AWS (Learner Lab) | Glue Job em `SUCCEEDED`; crawler concluído; consulta Athena na gold com resultado não vazio; `terraform destroy` ao fim de cada sessão; 6 evidências com data e hora | **Parcial.** Em 2026-12-07 o Glue Job rodou com `SUCCEEDED` sobre 5.000.000 de eventos (239 s) e o Athena foi verificado na gold (Q3 = 127.579.287,65). As evidências 1 a 6 estão salvas em `aws-lab/evidencias/` (7 arquivos, com dois prints do Athena; do aluno, que conferiu máscara e data/hora; eu não vi as imagens). O `destroy` foi executado pelo aluno em 2026-12-08 (`06-destroy.png`) e verificado depois, em 2026-12-08 11:28 (-0300), em sessão nova: bucket 404, job/crawler/database inexistentes, `terraform state list` vazio. A duração do destroy não foi registrada. |
| O9 | Estimar o custo para 1 TB por base | Conta com preço unitário, fonte, data e premissas, em `aws-lab/nuvem.md` | Estimativa teórica escrita, com o job medido no Lab (239 s, 478 DPU-s para 5M) e extrapolação linear para 1 TB, não validada. Continua em "MEDIR NO LAB" só o custo real do Athena no console de billing. |
| O10 | Documentação | Documentos exigidos pelo enunciado presentes (ver cronograma) | Parcial: ver "Cronograma" para a lista do que falta. |

## Dados e fontes

Todos os dados vêm do gerador determinístico `gerar_dados.py` (seed 42). Ele é fornecido pelo enunciado e **não foi alterado**, assim como `data/amostra/`.

| Dado | Formato | Campos principais | Amostra (`data/amostra/`) | Escala |
|---|---|---|---|---|
| Eventos | `events.jsonl`, `events.parquet` | `event_id`, `user_id`, `product_id`, `event_type`, `price`, `ts` | 7.730 bytes no JSONL (60 eventos, segundo `docs/DECISOES.md`) | 5.000.000 de eventos (`events.jsonl` 653.947.457 B; `events.parquet` 88.591.951 B; 50 usuários distintos; 1.250.000 reviews; medido em `docs/fundamentos.md`) |
| Produtos | `products.json`, `products.parquet` | `product_id`, `category`, `brand`, `price`, `title` | 1.416 bytes | 250.000 produtos (`products.json` 35.255.819 B; `products.parquet` 2.448.535 B; medido em `docs/fundamentos.md`) |
| Reviews | `reviews.jsonl` | `review_id`, `product_id`, `rating`, `text` | 1.772 bytes | gerado em escala |
| Títulos | `titles.txt` | texto livre | 215 bytes | gerado em escala |
| Features | `features.parquet` | `event_id`, `price`, `price_ratio`, `event_type_idx`, `user_bucket`, `converteu` | 6.009 bytes | gerado em escala |

Observações:

- Os tamanhos da amostra foram medidos com `wc -c` em 2026-12-07. O dataset em escala foi gerado e medido localmente (valores na tabela acima e em `docs/fundamentos.md`). Foi enviado ao S3 em 2026-12-07 (4 objetos, 887.662.819 B).
- O dataset em escala fica em `aws-lab/data/escala/` e é ignorado pelo git.
- Riscos de privacidade (`user_id` como identificador de comportamento de compra) estão tratados em `docs/fundamentos.md`.

## Ferramentas de Big Data

O ambiente é um container Docker com Python 3.10, JDK 17 e Spark 3.5.1 (pyspark). As versões estão fixadas em `requirements.txt`. A escolha vem de duas exigências do enunciado: a correção roda sem rede, e cada tema da disciplina pede uma abordagem diferente. Os argumentos completos de cada estágio ainda precisam ser escritos em `docs/DECISOES.md`, que hoje traz as entradas da nuvem preenchidas e o template vazio para os estágios locais.

| Ferramenta | Onde é usada | Por que |
|---|---|---|
| Docker (`python:3.10-slim-bookworm`) | Ambiente de todos os estágios locais | Reprodutibilidade exigida pelo enunciado: Python 3.10 e JDK 17 fixos, sem rede na correção. |
| Python puro (`collections`, `csv`, `json`) | `wordcount`, `nosql`, `nlp`, `dw`, `viz` | Os dados da amostra são minúsculos. O wordcount precisa das fases MapReduce explícitas (map, shuffle, reduce), e isso se mostra com mais clareza em código próprio do que num framework. |
| Spark Structured Streaming | `stream` | O enunciado exige consumo como fluxo. O código divide o `events.jsonl` em arquivos de 10 linhas e os lê com `readStream` em micro-lotes. Não há Kafka no projeto. |
| Spark RDD | `rdd` | Exigência de API de baixo nível: `map`, `filter` e `reduceByKey`. |
| Spark SQL | `sql` | Exigência de API estruturada com a agregação escrita em SQL. É a mesma regra da tabela gold `receita_por_categoria` na nuvem. |
| scikit-learn | `ml` | Configuração fixada pelo enunciado (DecisionTree, `random_state=42`, divisão 70/30). |
| Modelo de documento (em memória, em Python) | `nosql` | O catálogo é tratado como documentos independentes, e a contagem por categoria é uma agregação sobre eles. Não há servidor NoSQL em execução. |
| FastAPI + uvicorn | `api` | Serviço HTTP real, em processo próprio, com atendimento concorrente. Não vêm no `requirements.txt` do enunciado e foram instalados no `Dockerfile` com versões fixas. |
| Terraform (`aws` 5.31.0, `awscc` 1.9.0) | Infraestrutura da nuvem | Infraestrutura recriável por comando. O `awscc` é usado só para o bucket (ver "Revisão do desenho"). |
| Amazon S3 | Camadas `raw/`, `silver/`, `gold/` | Armazenamento de objetos barato e desacoplado do processamento. |
| AWS Glue (job `glueetl` 4.0, crawler, Data Catalog) | ETL e catálogo | Spark gerenciado, sem cluster para administrar. O Learner Lab permite usar a LabRole existente. |
| Amazon Athena | Consulta à gold | SQL sobre o S3 sem servidor, cobrado por volume escaneado. Permite comparar organizações físicas da tabela de eventos da silver (Parquet sem partição, Parquet particionado por `event_type` e JSON), via `aws-lab/scripts/compare_physical.sh`. |

## Arquitetura

![Arquitetura do pipeline MercadoFacil: camadas, fluxo e local de execução de cada componente](img/arquitetura.png)

Arquivo-fonte editável: [`img/arquitetura.py`](img/arquitetura.py). Rode `python3 docs/img/arquitetura.py` para regenerar a imagem (precisa de matplotlib).

### Decisões de desenho

**Duas zonas, local e nuvem.** A parte de cima (azul) roda inteira dentro do container, sem rede e sem credenciais AWS. É o que a correção automática executa. A parte de baixo (laranja) só existe com as credenciais do Learner Lab. Separar assim reflete a regra de avaliação do enunciado: a base da Parte B não depende da AWS, e a execução na nuvem entra como nota adicional.

**Fluxo da esquerda para a direita, em cinco camadas.** Origem (gerador e arquivos), ingestão, processamento, armazenamento ou saída, e consumo. A nuvem repete a mesma sequência: `ingest_raw.sh`, depois Glue Job, depois S3 (raw, silver, gold), depois Athena.

**O mesmo gerador alimenta os dois lados.** `gerar_dados.py` produz a amostra (`--modo amostra`) para os estágios locais e o dataset em escala (`--modo escala`) para a nuvem. A seta tracejada mostra essa ponte. O upload para o S3 é feito de fora da AWS, por `aws s3 cp` dentro de `ingest_raw.sh`, que por isso aparece em azul (roda local).

**Camadas raw, silver e gold no S3.** O raw guarda os arquivos sem alteração, para poder reprocessar. A silver guarda Parquet tipado e validado, e os registros rejeitados vão para `silver/quarentena/` com o motivo. A gold guarda as duas tabelas de negócio. A justificativa detalhada está em `docs/DECISOES.md` (entrada "Nuvem (b)").

**Crawler e Data Catalog entre a gold e o Athena.** O Athena não lê o S3 diretamente. Ele precisa das tabelas registradas, e o crawler `mercado-gold-crawler` faz esse registro em `bigdata_db`.

**Terraform fora do fluxo de dados.** Ele aparece à parte, com seta pontilhada, porque provisiona os recursos mas não toca nos dados. Na imagem a seta aponta para o crawler como representante dos recursos criados (bucket, banco, job, crawler).

**A API fica na zona local, na camada de consumo.** Ela só lê os arquivos produzidos pelos estágios (`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv`, `pipeline_summary.json`) e não escreve nada. Ela não consulta o Athena nem a gold da nuvem. Isso mantém o requisito de funcionar sem rede e sem AWS.

**Duas formas de consumo.** Localmente, clientes HTTP chamam a API. Na nuvem, o analista consulta o Athena. Os dois consumos são independentes.

**Limite do desenho.** O desenho mostra o job local (`aws-lab/job`) como parte da zona local porque o enunciado exige que a lógica de silver e gold rode sem AWS. A imagem não detalha cada um dos 11 estágios, e agrupa os que têm a mesma forma de execução.

## Riscos

| # | Risco | Efeito | Mitigação adotada ou prevista | Situação |
|---|---|---|---|---|
| R1 | Sessão do Learner Lab de cerca de 4 horas e credenciais temporárias | Perder o apply no meio da etapa | Scripts de sessão (`ingest_raw.sh`, `run_glue.sh`, `crawl_and_query.sh`, `destroy.sh`), `terraform destroy` ao fim de cada sessão e volume pequeno antes do completo | Mitigação testada em 2026-12-07: o pipeline completo levou cerca de 35 minutos, bem abaixo das 4 h. O destroy foi executado em 2026-12-08 e verificado. |
| R2 | SCP do Lab bloqueia `aws_s3_bucket` | `apply` falha | Uso de `awscc_s3_bucket` (ver "Revisão do desenho") | Medido: `awscc_s3_bucket` criado em 27 s. O `aws_s3_bucket` nativo não foi testado no Lab. |
| R3 | Sem criação de IAM no Lab | Job e crawler sem papel | LabRole referenciada por ARN (`var.arn_labrole`), zero `aws_iam_*` | Decidido no código. |
| R4 | Imagem Docker não constrói ou ambiente difere do pedido | Estágios não executam e não pontuam | Versões fixadas. A base foi trocada para `bookworm` (ver revisão). | Corrigido no `Dockerfile`. **Não reconstruí a imagem agora.** |
| R5 | Spark offline no container sem DNS | Spark falha ao resolver o IP local | `SPARK_LOCAL_IP=127.0.0.1` e `SPARK_MASTER_HOST=127.0.0.1` no `Dockerfile` | Configurado. |
| R6 | Saída do Spark em diretórios `part-*` | Arquivo de saída não encontrado | Consolidar em arquivo único antes de terminar cada estágio | Sujeito à checagem final (O2). |
| R7 | Custo teórico do 1 TB divergir do real | Estimativa sem medição | Premissas declaradas em `nuvem.md`. Medir tempo e DPU-hora no Lab. | Job medido (239 s, 478 DPU-s); 1 TB segue como extrapolação linear. Aberto: custo real do Athena. |
| R8 | Documentos incompletos ao fim do prazo | Perda de nota na Parte C | Cronograma abaixo, com a lista do que falta | Em aberto. |
| R9 | Credenciais ou estado do Terraform versionados por engano | Vazamento | `.gitignore` cobre `*.tfvars`, `*.tfstate`, `.terraform/` e `.env`. O `aws-lab/.gitignore` do enunciado também protege. | Mitigado. |
| R10 | Documentação inconsistente com o código | Avaliador vê dois valores | O código usa `G.1X` e `number_of_workers = 2`. | **Corrigida:** `nuvem.md` e `DECISOES.md` agora escrevem `G.1X`. |

## Cronograma

As datas vêm de `git log` e são as reais. Todos os horários estão em -0300.

### Feito (comprovado pelo histórico)

| Data e hora | Commit | Entrega |
|---|---|---|
| 2026-12-02 20:00 | `d4f2b32` | Enunciado, dados e material da prova (recebidos) |
| 2026-12-06 14:48 | `a9e4c5e` | Commit "Teste" (sem entrega funcional registrada) |
| 2026-12-07 19:31 | `0074c79` | `.gitignore` atualizado |
| 2026-12-07 19:31 | `8b8441d` | **Roteiro inicial** (`docs/ROTEIRO.md`) |
| 2026-12-07 19:32 | `cb46ce0` | `Dockerfile` e `run.sh` |
| 2026-12-07 19:32 | `3e57c92` | Esqueleto de `src/` com os 11 módulos |
| 2026-12-07 19:32 | `21425f3` | Terraform (`awscc_s3_bucket`, Glue job e crawler, outputs) |
| 2026-12-07 19:32 | `a219163` | Job PySpark raw, silver e gold |
| 2026-12-07 19:32 | `55655c3` | Scripts de sessão do Lab e checklist de evidências |
| 2026-12-07 19:32 | `2f0fb88` | `nuvem.md` e entradas de nuvem em `DECISOES.md` |
| 2026-12-07 19:32 | `f2b3566` | Testes P1 a P4 do job, smoke tests |
| 2026-12-07 20:08 | `60036a0` a `d168ef1` | Estágios `wordcount`, `nosql` (com round-trip), `stream`, `rdd`, `sql`, `ml`, `nlp`, `dw`, `viz`, `pipeline` |
| 2026-12-07 20:08 | `767ac60` | Estágio `api` (FastAPI) |
| 2026-12-07 20:08 | `eb9d941` | `run.sh` liga os 11 estágios, `Dockerfile` com fastapi e uvicorn |
| 2026-12-07 ~20:15 | (este commit) | `docs/planejamento.md` e `docs/img/arquitetura.*` |
| 2026-12-07 ~22:30 em diante | (sem commit) | Sessão do Learner Lab, cerca de 35 minutos de relógio: `plan` e `apply`, ingestão de 887.662.819 B, Glue Job (50k em 87 s; 5M em 239 s), crawler (2 tabelas após correção), consultas Athena e experimento de organização física. Correções de `glue.tf`, `crawl_and_query.sh` e `destroy.sh`, e preenchimento de `nuvem.md` |
| 2026-12-08 | (sem commit) | Prints de evidência 1 a 6 salvos em `aws-lab/evidencias/` (do aluno). `destroy` executado pelo aluno (`06-destroy.png`) e verificado às 11:28 (-0300) em sessão nova: bucket 404, job/crawler/database inexistentes, `terraform state list` vazio. Duração do destroy não registrada |

Os commits de 19:32 e de 20:08 foram feitos em lote, com o mesmo horário dentro de cada grupo. O histórico mostra a ordem lógica do trabalho, mas **não** mostra um desenvolvimento espalhado por dias.

### Pendente (não declaro como feito)

| Item | Referência |
|---|---|
| Conferir cabeçalhos, ordenação e casas decimais das saídas dos estágios no container (a imagem foi construída e os 10 estágios com `--output` passaram na amostra; o estágio `api` não consta nessa execução) | Etapa 8 do roteiro |
| Rodar o job localmente e comparar `receita_por_categoria` com a saída do `sql` | O7 |
| Escrever `docs/fundamentos.md` (inclui a conta do HDFS e riscos de privacidade) | Enunciado |
| Escrever `docs/modelo-dimensional.md` e `.sql` | Enunciado |
| Escrever `docs/visualizacao.md` e gerar 2 gráficos PNG em `docs/img/` | Enunciado |
| Escrever `docs/analise.md` | Enunciado |
| Escrever `docs/api.md` e testes da API | O4 |
| Preencher `docs/DECISOES.md` para os 11 estágios (hoje só a nuvem está preenchida) | Enunciado |
| Escrever `docs/USO_DE_IA.md` e `docs/ia/` | Enunciado |
| Registrar o custo real do Athena no console de billing | R7 |
| Entrega: PR somente com `entrega/<RA>.md` | Seção 6 do enunciado |

## Revisão do desenho: o que mudou em relação ao planejado e por quê

"Planejado" aqui significa `docs/ROTEIRO.md` (commit `8b8441d`) e a especificação em `.kiro/specs/aws-bigdata-pipeline/design.md`.

| Tema | Planejado | Como ficou | Por quê |
|---|---|---|---|
| Recurso do bucket S3 | O roteiro deixou a alternativa em aberto ("investigar") e o design previa o bucket como recurso do provider `aws` | `awscc_s3_bucket` (provider `awscc` 1.9.0), com Block Public Access embutido. O provider `aws` continua fixado em 5.31.0 para o resto. | A SCP do Learner Lab nega chamadas de metadados do S3 que o `aws_s3_bucket` faz no `create` e no `read` (por exemplo `GetAccelerateConfiguration`), segundo `docs/DECISOES.md` e `nuvem.md`. O `awscc` cria o bucket pela API CloudControl. Isso foi decidido a partir da documentação e de discussões públicas citadas em `nuvem.md`; o bloqueio do `aws_s3_bucket` **não foi testado no Lab**; já o `awscc_s3_bucket` foi criado no Lab em 27 s. |
| Tipo de worker do Glue | `G.1.X` no `design.md` e nas tasks | `worker_type = "G.1X"` em `aws-lab/infra/glue.tf` | `G.1.X` não é um valor aceito pelo Glue. O nome correto é `G.1X`. O código e a documentação (`nuvem.md`, `DECISOES.md`) usam `G.1X` (R10, corrigida). |
| Imagem base do Docker | Roteiro: `python:3.10-slim` | `python:3.10-slim-bookworm` | Segundo o comentário no `Dockerfile`, a tag `slim` atual passou a apontar para Debian trixie, que removeu o `openjdk-17` dos repositórios. Fixar `bookworm` mantém o JDK 17 exigido. |
| Dependências da API | Roteiro cita FastAPI e uvicorn, mas o `requirements.txt` do enunciado não os inclui | `pip install fastapi==0.110.0 uvicorn==0.29.0` no `Dockerfile`, com versões fixas | Sem isso o estágio `api` não executaria no container. O comentário no `Dockerfile` já indica que a escolha será justificada em `DECISOES.md`. |
| Estágio `stream` | Roteiro: "Structured Streaming com `maxFilesPerTrigger` ou socket/Kafka local" | Structured Streaming sobre um diretório de arquivos de 10 linhas, sem Kafka | A correção roda sem rede e sem broker. A fonte de arquivos dá fluxo real em micro-lotes sem serviço externo. |
| Estágio `nosql` | Roteiro: "MongoDB-like" | Modelo de documento em Python, sem servidor de banco | Sem rede e sem serviço extra no container. A contagem é uma agregação sobre os documentos, e o round-trip tem teste próprio. |
| Ferramenta do desenho | Excalidraw, com `.excalidraw` | Script Python com matplotlib (`docs/img/arquitetura.py`) e PNG gerado dele | Excalidraw não estava disponível e o Graphviz (`dot`) não estava instalado. O matplotlib foi instalado com `pip --user` para gerar o desenho. |
| Ordem planejamento e código | Planejamento antes de codar (Etapa 1 do roteiro) | Planejamento escrito depois do código | Ver "Nota sobre o momento deste documento". Não foi cumprido. |
| Arquitetura das camadas | Raw, silver e gold, com gold pelo estágio `sql` | Mantida, com a gold tendo duas tabelas (`receita_por_categoria`, `metricas_por_event_type`) | Sem mudança de conceito. A segunda tabela custa 3 grupos de agregação e dispensa leitura de outro dataset (justificativa em `DECISOES.md`, "Nuvem (d)"). |
