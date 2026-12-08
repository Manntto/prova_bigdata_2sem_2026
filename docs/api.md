# API de consulta (estágio `api`)

Serviço HTTP local, somente leitura, que expõe os resultados dos estágios
`sql`, `dw`, `viz` e `pipeline`. Implementação em `src/api.py`
(FastAPI + uvicorn). A justificativa da escolha está em `docs/DECISOES.md`.

## Arquitetura

```
data/amostra ──► sql ──► revenue_by_category.csv ──► dw ──► top_categories.csv ──► viz ──► dashboard_dataset.csv
      │                                                                                          │
      └────────────► pipeline ──► pipeline_summary.json                                          │
                                         │                                                       │
                                         ▼                                                       ▼
        revenue_by_category.csv + top_categories.csv + dashboard_dataset.csv + pipeline_summary.json
                                         │  (lidos uma vez, na inicialização)
                                         ▼
                                 api (uvicorn/ASGI, 0.0.0.0:<porta>)  ◄── clientes HTTP (curl, navegador, scripts)
```

A API é a camada de consumo do pipeline local. Ela não recalcula nada e não
escreve em disco: apenas serve os arquivos produzidos pelos estágios
anteriores. Roda localmente (no container ou na máquina), sem rede externa e
sem AWS.

## Contrato

Todas as respostas são JSON em UTF-8, com chaves ordenadas (recursivamente) e
sem escape de caracteres não ASCII. Valores monetários e percentuais são
**texto** com exatamente 2 casas decimais (`"679.58"`). `rank` é inteiro.

| Método e caminho | Status | Resposta |
|---|:---:|---|
| `GET /health` | 200 | `{"status": "ok"}` |
| `GET /receita-por-categoria` | 200 | lista de `{"category", "revenue"}`, ordenada por `category` |
| `GET /receita-por-categoria/{categoria}` | 200 | objeto `{"category", "revenue"}` |
| `GET /receita-por-categoria/{categoria}` | 404 | `{"erro": "<mensagem>"}` se a categoria não existir |
| `GET /top-categorias` | 200 | lista de `{"category", "pct_share", "rank", "revenue"}`, ordenada por `rank` (conteúdo de `dashboard_dataset.csv`) |
| `GET /resumo` | 200 | conteúdo de `pipeline_summary.json` |
| qualquer caminho inexistente | 404 | `{"erro": "Not Found"}` |
| método não permitido (ex.: `POST /health`) | 405 | `{"erro": "Method Not Allowed"}` |

Regras:

- **Busca por categoria é exata**: diferencia maiúsculas de minúsculas e não
  remove espaços. Com os dados da amostra (categorias em minúsculas),
  `/receita-por-categoria/eletronicos` responde 200 e
  `/receita-por-categoria/Eletronicos` responde 404. Caracteres especiais
  devem vir codificados na URL (ex.: `%C3%B4`).
- Ordenação: `/receita-por-categoria` por `category` crescente;
  `/top-categorias` por `rank` crescente.
- Erros sempre têm o formato `{"erro": "<mensagem>"}`.

Arquivos de entrada (nomes obrigatórios no diretório `--input`):
`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv`,
`pipeline_summary.json`. Se algum faltar ou estiver inválido, o processo
imprime `[api] ...` no stderr e sai com código 1.

## Como subir

Os 4 arquivos de entrada vêm dos estágios anteriores. Exemplo completo sobre
a amostra, dentro do container:

```bash
docker build -t bigdata .
O=/tmp/saidas
./run.sh sql      --input data/amostra               --output $O/revenue_by_category.csv
./run.sh dw       --input $O/revenue_by_category.csv --output $O/top_categories.csv
./run.sh viz      --input $O/top_categories.csv      --output $O/dashboard_dataset.csv
./run.sh pipeline --input data/amostra               --output $O/pipeline_summary.json
```

Subir a API (primeiro plano, até Ctrl+C; porta padrão 8000):

```bash
./run.sh api --input <diretório> [--port N]
```

Via Docker, publicando a porta no host:

```bash
docker run --rm -p 8000:8000 -v "$PWD":/app -v /caminho/saidas:/dados:ro \
    bigdata ./run.sh api --input /dados --port 8000
```

A API fica pronta em menos de 2 segundos nos testes e escuta em `0.0.0.0`.

## Como chamar (exemplos reais)

As respostas abaixo foram obtidas executando a API no container, sem rede,
sobre as saídas reais dos estágios `sql`, `dw`, `viz` e `pipeline` aplicados a
`data/amostra`. O corpo vem em uma linha só, como a API envia.

```bash
curl -i http://localhost:8000/health
```
```
HTTP 200
{"status":"ok"}
```

```bash
curl http://localhost:8000/receita-por-categoria
```
```
HTTP 200
[{"category":"eletronicos","revenue":"679.58"},{"category":"livros","revenue":"885.52"},{"category":"moda","revenue":"251.16"}]
```

```bash
curl http://localhost:8000/receita-por-categoria/eletronicos
```
```
HTTP 200
{"category":"eletronicos","revenue":"679.58"}
```

Categoria inexistente (a busca é exata, então `Eletronicos` também não é
encontrada):

```bash
curl -i http://localhost:8000/receita-por-categoria/Eletronicos
```
```
HTTP 404
{"erro":"categoria 'Eletronicos' não encontrada"}
```

```bash
curl http://localhost:8000/top-categorias
```
```
HTTP 200
[{"category":"livros","pct_share":"48.76","rank":1,"revenue":"885.52"},{"category":"eletronicos","pct_share":"37.42","rank":2,"revenue":"679.58"},{"category":"moda","pct_share":"13.83","rank":3,"revenue":"251.16"}]
```

```bash
curl http://localhost:8000/resumo
```
```
HTTP 200
{"categorias_ranqueadas":["livros","eletronicos","moda"],"event_counts":{"add_to_cart":14,"purchase":6,"view":40},"ml_accuracy":0.9444,"products_por_categoria":{"eletronicos":4,"livros":3,"moda":3},"sentiment_counts":{"neg":10,"neu":3,"pos":2},"top_category":"livros","usuarios_com_receita":6}
```

Rota inexistente e método não permitido:

```bash
curl -i http://localhost:8000/nada
curl -i -X POST http://localhost:8000/health
```
```
HTTP 404
{"erro":"Not Found"}

HTTP 405
{"erro":"Method Not Allowed"}
```

## Concorrência

O serviço roda num processo próprio, sob uvicorn (servidor ASGI com laço de
eventos `asyncio`). Conexões simultâneas são aceitas pelo laço de eventos.
Os handlers dos endpoints de dados são funções síncronas (`def`), que o
FastAPI executa no threadpool do Starlette, então uma requisição lenta não
bloqueia as demais. O handler de erros é `async`, mas não faz I/O. Os dados
são um dicionário em memória que só é lido depois da inicialização, então não
há estado compartilhado mutável e não são necessários locks.

O teste `test_requisicoes_concorrentes` dispara 20 requisições simultâneas
(`ThreadPoolExecutor`) contra o serviço real e exige 200 em todas.

## Testes

```bash
docker run --rm --network none -v "$PWD":/app bigdata python3 -m pytest tests/test_api.py -q
```

Os testes sobem `src/api.py` em subprocesso, numa porta livre, e consultam via
`urllib` (sem `httpx`, que não está no ambiente). As entradas são fixtures
escritas à mão, sem Spark. Também verificam que a API não altera os arquivos
de entrada (hash SHA-256 antes e depois).

## Limitações

- Os dados são lidos **só na inicialização**. Se os arquivos mudarem, é
  preciso reiniciar a API.
- Sem autenticação, sem TLS e sem limitação de taxa. Escuta em `0.0.0.0`:
  use apenas em rede local ou confiável.
- Um único processo uvicorn, sem workers adicionais. É suficiente para o
  volume pequeno (poucas categorias, tudo em memória), mas não escala
  horizontalmente por conta própria.
- Sem paginação nem filtros: as listas são pequenas (uma linha por categoria).
- A busca por categoria é exata (maiúsculas, acentos e espaços contam).
