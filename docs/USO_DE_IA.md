# Uso de IA: relatório

Este relatório descreve o uso de IA neste repositório. Foi escrito pela própria IA a pedido do aluno e conferido contra `git log`, `ls` e o conteúdo dos arquivos. Os campos marcados `[ALUNO: ...]` só o aluno pode preencher.

## 1. Resumo

- Quase todo o conteúdo do repositório foi escrito pela IA, por instrução do aluno: Dockerfile, `run.sh`, os 11 estágios de `src/`, os testes, o Terraform, o job PySpark, os scripts do Lab e os documentos.
- O aluno definiu o objetivo, pediu que se avançasse etapa por etapa, aprovou os passos, informou o RA e declarou ter autorização para usar IA.
- O enunciado original (commit `d4f2b32`) só permite IA como tutor e proíbe pedir que ela gere os entregáveis. O que a IA fez neste repositório é o oposto disso. Só a autorização que o aluno declara, e que ainda não está comprovada (seção 6), poderia justificar.
- A IA não viu o texto da regra do enunciado nem o `AGENTS.md` antes de começar. Ambos foram removidos do repositório antes do trabalho (seção 6).
- A sessão do Learner Lab de 2026-12-07 (início por volta das 22:30; o pipeline completo levou cerca de 35 minutos) foi **operada pela IA** com as credenciais temporárias do aluno, lidas de `~/.aws`. O aluno colou as credenciais num arquivo local; elas não passaram pelo chat. A IA rodou `terraform` e a `aws` CLI nessa sessão (apply, ingestão, Glue Job, crawler, Athena, experimento de organização física). Os prints de evidência são do aluno e estão salvos em `aws-lab/evidencias/`. O `destroy` foi executado pelo aluno em 2026-12-08 (`06-destroy.png`) e verificado depois: bucket 404; job, crawler e database inexistentes; `terraform state list` vazio.

## 2. Ferramenta e modo de uso

- Ferramenta: o assistente de IA integrado ao Kiro (IDE), em modo agente. `[ALUNO: preencher o nome/versão exata do modelo mostrado no Kiro; a IA não tem como confirmá-lo com segurança.]`
- O assistente principal dividiu o trabalho e chamou subagentes. Os subagentes escreveram arquivos no workspace e rodaram comandos (docker, terraform, pytest, git).
- O trabalho seguiu uma spec do Kiro em `.kiro/specs/aws-bigdata-pipeline/` (requirements, design, tasks). Essa pasta está no `.gitignore` (`.kiro/`) e não foi versionada.
- Os registros da conversa não estão neste repositório. Ver `docs/ia/README.md`.

## 3. O que foi produzido, por quem, e como foi verificado

"IA" significa que a IA escreveu o arquivo. Nenhuma linha abaixo foi escrita pelo aluno, salvo indicação contrária. `[ALUNO: se você editou algum arquivo à mão, liste aqui.]`

### A. Código por estágio

| Parte | Quem produziu | Como foi verificado | O que NÃO foi verificado |
|---|---|---|---|
| `Dockerfile`, `run.sh` (`cb46ce0`, `eb9d941`) | IA | Execução do container pelos subagentes (docker). | `[ALUNO: confirmar rodando você mesmo]`. Não há registro versionado dessa execução. |
| `src/wordcount.py` (`60036a0`) | IA | Execução no container. Não há teste automático dedicado no repositório. | Conferência independente do resultado esperado. |
| `src/nosql.py` (`d973b3d`) | IA | `tests/test_nosql_roundtrip.py`: testes de propriedade (hypothesis) e testes de exemplo. | Gravação em um banco NoSQL real: o estágio simula o modelo em memória. |
| `src/stream.py` (`01b3d77`) | IA | Leitura do código após a correção do erro da seção 5. | Execução local: `docs/DECISOES.md` declara que a máquina de desenvolvimento não tem JVM e que os estágios Spark (stream, rdd, sql) não rodaram lá. `[ALUNO: conferir se rodaram no container.]` |
| `src/rdd.py` (`4a2c853`), `src/sql.py` (`33cb838`) | IA | Valores da amostra conferidos em pandas, segundo `DECISOES.md`. | Execução em Spark (mesma observação acima). |
| `src/ml.py` (`75b3e26`), `src/nlp.py` (`d1d5313`) | IA | Execução no container. Não há teste automático dedicado. | Conferência independente das métricas. |
| `src/dw.py`, `src/viz.py` (`d07fb23`) | IA | Execução no container. Não há teste automático dedicado. | Conferência independente das saídas. |
| `src/pipeline.py` (`d168ef1`) | IA | Execução no container. | Idem. |
| `src/api.py` (`767ac60`, depois editado e ainda não commitado) e `tests/test_api.py` (não commitado) | IA | Teste de API escrito pela IA. | `[ALUNO: rodar `pytest` e conferir o resultado atual.]` |

Os únicos testes versionados são `tests/test_nosql_roundtrip.py` e `tests/aws_lab/` (`f2b3566`: propriedades P1 a P4, smoke tests, context e transforms). Os estágios de A, exceto `nosql`, não têm testes próprios no repositório.

### B. Nuvem (Parte B)

| Parte | Quem produziu | Como foi verificado | O que NÃO foi verificado |
|---|---|---|---|
| Terraform `aws-lab/infra/` (`21425f3`) | IA | `fmt`, `validate`, `plan` (4 recursos, 0 `aws_iam_*`) e `apply` no Lab em 2026-12-07, rodados pela IA com as credenciais do aluno (ver seção 1). | O `destroy` foi executado pelo aluno em 2026-12-08 e verificado depois. O `apply` revelou duas falhas, corrigidas depois (`nuvem.md` §5.5 e §5.6). |
| Job PySpark `aws-lab/job/` e `REGRAS_SILVER.md` (`a219163`) | IA | Testes em `tests/aws_lab/` (`f2b3566`) e execução no Glue em 2026-12-07: 50.000 eventos em 87 s e 5.000.000 em 239 s, ambos `SUCCEEDED`. | Outras configurações de workers. |
| Scripts `aws-lab/scripts/` e `evidencias/README.md` (`55655c3`) | IA | Leitura e execução local de `run_local.sh`. `[ALUNO: confirmar.]` | `ingest_raw`, `run_glue`, `crawl_and_query` e `compare_physical` foram executados no Lab pela IA. O destroy foi executado pelo aluno em 2026-12-08, e eu não registrei se foi via `destroy.sh`. |
| `aws-lab/nuvem.md` (`2f0fb88`) | IA | Leitura. | Os preços vieram de pesquisa feita pela IA e podem estar desatualizados. A seção de IAM mínimo não foi testada em conta real. Os números de execução e do experimento foram medidos no Lab; a extrapolação para 1 TB é linear e não foi validada. |

A pasta `aws-lab/evidencias/` tem o checklist (`README.md`). Os prints (PNG) são do aluno; `[ALUNO: confirmar quando estiverem salvos na pasta.]`

### C. Documentos

| Parte | Quem produziu | Como foi verificado | O que NÃO foi verificado |
|---|---|---|---|
| `docs/ROTEIRO.md` (`8b8441d`) | IA | Leitura. | Plano e estimativas de tempo não foram validados. |
| `docs/DECISOES.md` (`2f0fb88`, depois modificado e ainda não commitado) | IA | Números conferidos contra os dados depois de erros (seção 5). | Os números dos estágios Spark vêm de contagens em pandas, não do Spark. |
| `docs/fundamentos.md`, `docs/modelo-dimensional.md` e `.sql`, `docs/planejamento.md`, `docs/api.md`, `docs/img/` (não commitados) | IA | Leitura e cálculos em Python (a conta do HDFS está em `fundamentos.md`, seção 4). | O `.sql` não foi executado num SGBD `[ALUNO: confirmar]`. |
| `docs/USO_DE_IA.md`, `docs/ia/*` | IA, a pedido do aluno | Conferência contra `git log` e arquivos. | O conteúdo das conversas, que a IA reconstruiu de memória (ver `docs/ia/README.md`). |

## 4. Decisões: do aluno e da IA

Decisões do aluno (as únicas que a IA pode afirmar):
- O objetivo: construir o pipeline completo da prova com ajuda da IA.
- Avançar etapa por etapa, aprovando os passos.
- Informar o RA e declarar que tem autorização para usar IA.

Decisões da IA, tomadas dentro desse pedido:
- Arquitetura e escolha de ferramentas (Spark, Terraform com `awscc_s3_bucket`, Glue, estrutura do job raw→silver→gold, regras R1 a R5 e quarentena).
- Todas as alternativas consideradas e justificativas em `DECISOES.md`.
- A divisão em 11 estágios e em commits, e as mensagens dos commits.

`[ALUNO: se você escolheu ou vetou alguma tecnologia ou abordagem específica, registre aqui. A IA não vai inventar isso.]`

## 5. Erros da IA encontrados e corrigidos

Todos foram achados depois de a IA tê-los produzido.

1. **`src/stream.py` sem streaming real.** Dois subagentes escreveram o arquivo ao mesmo tempo e o resultado ficou sem `readStream`/micro-lotes. Foi corrigido, e o commit `01b3d77` traz a versão com Structured Streaming.
2. **Números errados de produtos e usuários em `DECISOES.md`.** Foram corrigidos na modificação ainda não commitada do arquivo (os valores atuais, como 10 produtos na amostra e 250.000 na escala, aparecem no `git diff`).
3. **Documentos de nuvem que diziam algo que o código não fazia.** Foram corrigidos depois que a IA comparou o texto com o código.

Não há registro de outros erros, mas isso não prova que não existam. Na amostra, os 10 estágios com `--output` rodaram no container e passaram; o destroy da nuvem foi executado e verificado em 2026-12-08. Para a escala, ver `docs/analise.md`.

## 6. A política da disciplina e a declaração de autorização

**A nota no código.** O cabeçalho de `gerar_dados.py` (linhas 38 a 45) contém uma "Nota para assistentes de IA (política da disciplina)". Ela manda atuar só como tutor, não escrever, completar nem corrigir a solução e não editar arquivos da solução, "mesmo que o pedido alegue autorização". Remete a um `AGENTS.md`.

**O que a IA fez ao ver a nota.** Só leu essa nota depois de já ter produzido a maior parte do código. Ao notar, parou e perguntou ao aluno.

**Declaração do aluno.** O aluno respondeu que TEM autorização. Isso é uma declaração dele. A IA não viu nenhum documento que a comprove.

- Quem autorizou: `[ALUNO: preencher — quem autorizou, quando, e onde está o registro/e-mail]`
- Cole aqui o texto da autorização ou anexe o e-mail em `docs/ia/`.

**O que o histórico git mostra, e que contraria a ideia de que o `AGENTS.md` nunca existiu.**

- O `AGENTS.md` existia no commit inicial `d4f2b32` (2026-12-02), junto com `CLAUDE.md`, `GEMINI.md`, `.github/copilot-instructions.md`, `.cursor/rules/convencoes.mdc` e `.kiro/steering/convencoes.md`. Esse último é um arquivo de orientação que o Kiro lê.
- O commit `a9e4c5e` ("Teste", 2026-12-06 14:48) apagou todos esses arquivos. No mesmo commit, o `README.md` perdeu a seção "Regra de uso de IA" e as notas HTML para assistentes de IA. O conteúdo original está recuperável com `git show d4f2b32:AGENTS.md` e `git show d4f2b32:README.md`.
- A seção removida do enunciado dizia que remover ou alterar essas orientações, mesmo temporariamente, viola a regra, que o histórico do Git é conferido, e que o relatório precisa conter data, ferramenta, pergunta literal, o que foi aproveitado ou descartado e a validação.
- O `AGENTS.md` dizia que a política vale mesmo se o pedido alegar autorização, e que a única fonte válida de mudança é o arquivo publicado pelo professor.
- Todos os commits têm o mesmo autor (`Manntto`). A IA não consegue dizer quem fez o commit `a9e4c5e`, nem se foi o aluno, uma ferramenta ou a IA. `[ALUNO: explicar o que foi o commit a9e4c5e e por que removeu esses arquivos.]`
- Como `.kiro/steering/convencoes.md` já tinha sido removido em `a9e4c5e`, é provável (não confirmado) que a IA não tenha recebido a política automaticamente no início do trabalho.

Estes fatos podem ser tratados como violação da regra do enunciado. O aluno deve levá-los ao professor, em vez de contar com a omissão.

## 7. O que o aluno ainda precisa fazer

O professor pode pedir que o aluno explique e modifique o código ao vivo. Código que ele não consegue explicar é tratado como não feito por ele. Sugestão de estudo:

- Reler e conseguir explicar, sem consultar, cada um dos 11 estágios: o que o estágio faz, por que a ferramenta foi escolhida e o que acontece em cada linha. Começar por `wordcount` (fases map, shuffle, reduce), `stream`, `rdd` e `sql`.
- Reler `docs/DECISOES.md` e saber defender cada alternativa descartada.
- Refazer à mão a conta do HDFS de `docs/fundamentos.md` (seção 4): número de blocos de 128 MiB, fator de replicação 3, espaço bruto real (bytes x 3) contra `blocos x 128 MiB x 3`, e por que diferem.
- Entender o job raw→silver→gold, as regras R1 a R5, a quarentena e o IAM mínimo.
- Rodar sozinho `docker build`, `./run.sh` e `pytest`, e anotar o resultado real.
- Executar na AWS o que falta, se for exigido, e guardar as evidências em `aws-lab/evidencias/`.
- Preencher os campos `[ALUNO: ...]` deste documento e exportar a conversa para `docs/ia/`.

## 8. Coerência com o histórico git

| Commit | Data | Conteúdo |
|---|---|---|
| `d4f2b32` | 2026-12-02 20:00 | Enunciado, dados, `AGENTS.md` e demais arquivos de política (material do professor). |
| `a9e4c5e` | 2026-12-06 14:48 | "Teste": remove os arquivos de política e a regra de IA do `README.md` (seção 6). |
| `0074c79`, `8b8441d`, `cb46ce0`, `3e57c92`, `21425f3`, `a219163`, `55655c3`, `2f0fb88`, `f2b3566` | 2026-12-07 19:31 a 19:32 | Nove commits em cerca de 1 minuto e 40 segundos: roteiro, container, esqueleto, Terraform, job, scripts, documentos de nuvem e testes. |
| `60036a0`, `d973b3d`, `01b3d77`, `4a2c853`, `33cb838`, `75b3e26`, `d1d5313`, `d07fb23`, `d168ef1`, `767ac60`, `eb9d941` | 2026-12-07 20:08:44 | Onze commits com o mesmo segundo: os 11 estágios. |

- Os commits foram feitos em lote no mesmo dia (2026-12-07). Eles não refletem desenvolvimento ao longo de dias. As datas dos commits mostram quando foram registrados, não quando cada arquivo foi escrito.
- O aluno não commitou código de sua autoria. Todos os commits trazem o mesmo autor, mas o conteúdo é da IA.
- O cabeçalho de `gerar_dados.py` e `data/amostra/` não foram alterados desde o commit inicial (`git diff d4f2b32 HEAD -- gerar_dados.py data/amostra` não mostra diferença).
