# Resumo das sessões com a IA

**Resumo reconstruído, não é a transcrição.** Foi escrito pela IA a partir do que ela sabe da conversa e do histórico git. Não traz falas literais, e as perguntas do aluno estão descritas, não citadas. Pode haver omissões e imprecisões. Vale mais a transcrição que o aluno deve exportar (ver `README.md`).

Datas: só os commits têm data confiável. A IA não registrou a hora de cada etapa da conversa.

## Etapas, em ordem

1. **Spec de requisitos.** O aluno pediu o pipeline de dados da prova. A IA, por meio do fluxo de specs do Kiro, escreveu `.kiro/specs/aws-bigdata-pipeline/requirements.md`. O aluno aprovou as etapas, segundo o que foi relatado à IA.
2. **Design.** A IA escreveu o `design.md` da Parte B (nuvem): Terraform, job do Glue raw→silver→gold, validação, quarentena, propriedades P1 a P4 de teste.
3. **Tasks.** A IA escreveu `tasks.md` com a lista de tarefas.
4. **Implementação da Parte B.** Subagentes escreveram o Terraform, o job PySpark, os scripts do Lab, os testes e os documentos de nuvem. Rodaram pytest e comandos terraform/docker no workspace. Commits em `0074c79`, `21425f3`, `a219163`, `55655c3`, `2f0fb88`, `f2b3566` (2026-12-07, 19:31 a 19:32).
5. **Roteiro.** A IA escreveu `docs/ROTEIRO.md` (plano em etapas, com resumos de estudo). Commit `8b8441d`.
6. **Implementação da Parte A.** A IA e subagentes escreveram `Dockerfile`, `run.sh`, o esqueleto de `src/` e depois os 11 estágios. Nessa fase, dois subagentes escreveram `src/stream.py` ao mesmo tempo e o arquivo ficou sem streaming real. A IA achou o problema e o corrigiu. Os números de produtos e usuários em `docs/DECISOES.md` estavam errados, foram achados e corrigidos. Commits `cb46ce0`, `3e57c92`, `60036a0` a `eb9d941`.
7. **Commits.** Foram feitos em lote no mesmo dia: 9 commits entre 19:31 e 19:32 e 11 commits no mesmo segundo (20:08:44) de 2026-12-07.
8. **Documentos da Parte C.** A IA escreveu `docs/fundamentos.md` (inclui a conta do HDFS), `docs/modelo-dimensional.md/.sql`, `docs/planejamento.md`, `docs/api.md` e `docs/img/`, mais `tests/test_api.py` e mudanças em `src/api.py` e `docs/DECISOES.md`. Também achou que os documentos de nuvem diziam algo que o código não fazia, e os corrigiu. Esses arquivos não estavam commitados quando este resumo foi escrito.
9. **Achado da política.** Depois de produzir a maior parte do código, a IA leu a nota "política da disciplina" no cabeçalho de `gerar_dados.py`, que manda atuar só como tutor e remete a `AGENTS.md`. Parou e perguntou ao aluno. Segundo o que a IA registrou, o aluno respondeu que tem autorização. A IA não viu documento que comprove isso.
10. **Verificação do histórico para este relatório.** Ao escrever `USO_DE_IA.md`, a IA conferiu o git e viu que o `AGENTS.md` existia no commit inicial `d4f2b32` e foi apagado no commit `a9e4c5e` ("Teste", 2026-12-06), junto com a regra de IA do `README.md`. A IA não sabe quem fez esse commit. Ver a seção 6 de `../USO_DE_IA.md`.

## O que este resumo não cobre

- Mensagens e perguntas literais do aluno.
- Nome e versão do modelo usado.
- Quais comandos cada subagente rodou, e com que saída exata.
- Qualquer conversa fora do assistente do Kiro.
