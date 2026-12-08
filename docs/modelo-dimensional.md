# Modelo dimensional MercadoFacil

DDL completo e consulta analítica: [`modelo-dimensional.sql`](modelo-dimensional.sql).

## 1. Fontes (amostra em `data/amostra`)

| Arquivo | Campos | Observação |
|---|---|---|
| `events.jsonl` | event_id, user_id, product_id, event_type, price, ts | 60 eventos: 40 view, 14 add_to_cart, 6 purchase. `ts` em epoch (UTC). |
| `products.json` | product_id, category, brand, price, title | 10 produtos. |
| `reviews.jsonl` | review_id, product_id, rating, text | 15 reviews, sem usuário e sem data. |

## 2. Esquema estrela

```
dim_tempo ─┐
dim_usuario ─┤
dim_produto ─┼── fato_evento          dim_produto ── fato_review
dim_tipo_evento ─┘
```

**Estrela, não flocos de neve.** `category` e `brand` ficam desnormalizadas em `dim_produto`. Há poucos valores, a dimensão é pequena e o ganho de espaço de normalizar seria desprezível. A estrela exige um JOIN a menos por consulta e é a forma natural de consumir no Athena/BI.

## 3. Grão e fatos

### `fato_evento`: 1 linha por evento (`event_id`)
É o grão mais baixo disponível, o que permite agregar por qualquer dimensão (funil, categoria, hora). Contém view, add_to_cart e purchase, que são o mesmo processo de negócio (jornada de navegação e compra) e têm as mesmas dimensões.

### `fato_review`: 1 linha por review (`review_id`)
Uma review não tem usuário, instante nem tipo de evento. Ela se liga apenas ao produto. Se fosse colocada em `fato_evento`, haveria linhas com chaves nulas e medidas que só fazem sentido em parte das linhas. Também haveria risco de duplicar contagens ao cruzar eventos e reviews pelo produto (relação N:N). Por isso os grãos são separados. A análise conjunta (ex.: conversão × rating médio) usa *drill-across*: agrega cada fato por `dim_produto` e junta os resultados.

## 4. Dimensões e chaves

| Tabela | Chave substituta | Chave natural | Notas |
|---|---|---|---|
| `dim_produto` | `produto_sk` | `product_id` | category, brand, title, preço de catálogo, vigência (SCD 2). |
| `dim_usuario` | `usuario_sk` | `user_id` | Só tem `user_id` na amostra (não há cadastro). |
| `dim_tempo` | `tempo_sk` = AAAAMMDDHH | data + hora | Derivada de `ts` em UTC. Grão de 1 hora, com ano, mês, dia, hora, dia da semana. O instante exato fica em `fato_evento.ts_epoch`. |
| `dim_tipo_evento` | `tipo_evento_sk` | `event_type` | Só 3 valores. Tem a flag `eh_receita` (1 só em purchase). |
| `event_id`, `review_id` | n/a | n/a | Dimensões degeneradas, usadas como PK do fato (identificam o fato e não têm atributos). |

- **Surrogate vs natural.** Chaves substitutas inteiras isolam o DW de mudanças na origem e são necessárias para versionar produtos (SCD 2), já que o mesmo `product_id` terá várias linhas. As chaves naturais ficam como atributos para rastreabilidade.
- **`user_id` sem cadastro.** O fato nunca recebe FK nula. Usuário ausente ou não encontrado na dimensão aponta para o membro `usuario_sk = -1` ("desconhecido"). Um usuário que aparece só no evento (como na amostra) é inserido na dimensão como *inferred member* e completado quando o cadastro chegar. Pelo mesmo princípio, produto não encontrado deve ser tratado com um membro desconhecido em `dim_produto`.
- **`dim_tipo_evento` como dimensão, não degenerada.** Ela guarda a regra "só purchase gera receita" em um lugar só e permite acrescentar tipos novos sem mudar o esquema. O custo é um JOIN pequeno.

## 5. Medidas e aditividade

| Medida | Tabela | Tipo | Observação |
|---|---|---|---|
| `qtd_eventos` (=1) | fato_evento | Aditiva | Pode ser somada em todas as dimensões. É a base de views, compras e conversão. |
| `receita` | fato_evento | Aditiva | Vale `price` do evento **somente em purchase** e 0 nos demais. |
| `preco_evento` | fato_evento | Não aditiva | É o preço no instante do evento. Somá-lo em view ou add_to_cart não é receita. Serve para médias, mínimos e máximos. |
| `qtd_reviews` (=1) | fato_review | Aditiva | |
| `rating` | fato_review | Não aditiva | Somar notas não tem sentido. Usar `AVG(rating)`, ou guardar soma e contagem para agregar corretamente em níveis superiores. |
| Taxa de conversão, ticket médio | calculadas | Não aditivas | São razões. Calcular sempre como razão das somas (SUM/SUM), nunca somar nem tirar média de taxas. |

Não há medida semi-aditiva nesta modelagem. Ela surgiria com saldos ou estoque, que somam em produtos mas não no tempo.

**Preço do evento vs catálogo.** O `price` do evento é o valor praticado no momento e pode divergir de `products.price`. Por isso a receita usa o preço do evento, e o preço de catálogo fica em `dim_produto` apenas como atributo descritivo. Só o `price` de purchase é receita. O mesmo campo em view e add_to_cart é um preço exibido, e somá-lo infla a receita.

## 6. SCD de `dim_produto`: tipo 2

`category`, `brand` e o preço de catálogo podem mudar ao longo do tempo. Com tipo 1 (sobrescrever), vendas passadas seriam reatribuídas à categoria nova e os relatórios históricos mudariam. Com tipo 2, cada mudança cria uma nova linha com novo `produto_sk`, `vigencia_ini`, `vigencia_fim` e `atual`. O fato aponta para a versão vigente no `ts` do evento. O custo é um ETL mais elaborado (lookup por data) e mais linhas. Como o catálogo é pequeno, esse custo é baixo. `title` pode ser tipo 1 (correções de texto).

## 7. Validação

O DDL foi carregado em SQLite (módulo `sqlite3` do Python, com `PRAGMA foreign_keys=ON`). Um ETL curto, mantido em `/tmp` e fora do repositório, leu `events.jsonl`, `products.json` e `reviews.jsonl` e preencheu o modelo:

| Tabela | Linhas |
|---|---|
| dim_produto | 10 |
| dim_usuario | 40 (39 usuários + membro -1) |
| dim_tempo | 1 |
| dim_tipo_evento | 3 |
| fato_evento | 60 |
| fato_review | 15 |

`PRAGMA foreign_key_check` não retornou violações, e a soma de `receita` em `fato_evento` foi 1816.26.

Observação: toda a amostra cai em 1 hora (2024-01-01, 00h UTC, uma segunda-feira). Por isso a consulta abaixo agrupa por categoria. Agrupar por dia da semana daria um único valor nesta amostra, embora o modelo suporte essa análise.

## 8. Consulta analítica

**Pergunta de negócio:** por categoria, qual é a receita, o ticket médio e a taxa de conversão de view para purchase (compras ÷ visualizações)? Isso mostra quais categorias monetizam melhor e quais atraem tráfego sem converter.

```sql
SELECT p.category                                              AS categoria,
       SUM(CASE WHEN t.event_type = 'view'     THEN f.qtd_eventos ELSE 0 END) AS views,
       SUM(CASE WHEN t.event_type = 'purchase' THEN f.qtd_eventos ELSE 0 END) AS compras,
       ROUND(SUM(f.receita), 2)                                AS receita,
       ROUND(SUM(f.receita) * 1.0 /
             NULLIF(SUM(CASE WHEN t.event_type = 'purchase' THEN f.qtd_eventos ELSE 0 END), 0), 2) AS ticket_medio,
       ROUND(100.0 * SUM(CASE WHEN t.event_type = 'purchase' THEN f.qtd_eventos ELSE 0 END) /
             NULLIF(SUM(CASE WHEN t.event_type = 'view' THEN f.qtd_eventos ELSE 0 END), 0), 1) AS conversao_pct
FROM fato_evento f
JOIN dim_produto     p ON p.produto_sk = f.produto_sk
JOIN dim_tipo_evento t ON t.tipo_evento_sk = f.tipo_evento_sk
JOIN dim_tempo       d ON d.tempo_sk = f.tempo_sk
GROUP BY p.category
ORDER BY receita DESC;
```

**Resultado real na amostra** (executado no SQLite):

| categoria | views | compras | receita | ticket_medio | conversao_pct |
|---|---|---|---|---|---|
| livros | 16 | 2 | 885.52 | 442.76 | 12.5 |
| eletronicos | 16 | 2 | 679.58 | 339.79 | 12.5 |
| moda | 8 | 2 | 251.16 | 125.58 | 25.0 |

Leitura: livros lidera em receita e ticket médio. Moda tem a maior conversão (25%) e o menor ticket. A amostra é muito pequena (6 compras), então esses números só demonstram a mecânica e não sustentam conclusões de negócio.
