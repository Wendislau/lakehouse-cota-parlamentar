# Decisões em detalhe

O README traz cada decisão em uma linha; aqui ficam os números que a sustentam.

## Fonte: API REST paginada

| | |
|---|---|
| Base | `https://dadosabertos.camara.leg.br/api/v2` (JSON, pública, **sem chave**) |
| Deputados | `GET /deputados?idLegislatura=57&itens=100` → 879 registros em 9 páginas, 649 deputados distintos |
| Despesas | `GET /deputados/{id}/despesas?ano={ano}[&mes=..]&itens=100` → 235.725 itens em 2.731 páginas (2025) |
| Status | `GET /deputados/{id}` → nome, partido e UF do último status |
| Paginação | no máximo 100 itens por página; links `next`/`last`; total no cabeçalho `X-Total-Count` |

A primeira versão usava o arquivo anual `Ano-{ano}.json.zip`. A troca para a API exercita paginação,
`X-Total-Count` e falhas de rede (8 threads, timeout, nova tentativa com espera crescente em 429, 5xx
e respostas interrompidas). Antes da troca, os 4.084 documentos do arquivo de 10 deputados estavam
todos na API, com o mesmo valor. As **lideranças partidárias** não são deputados e não aparecem na
rota de despesas (937 lançamentos, R$ 1,1 mi em 2025 no arquivo anual).

## Extração incremental (`modo`)

A consulta, e não só a gravação, é incremental. O parâmetro `modo` do Job decide quais meses vão à API
(`meses_consulta` em [`src/cota_lib.py`](../src/cota_lib.py), coberta por testes):

| `modo` | `ano` | Meses consultados |
|---|---|---|
| `incremental` (padrão) | ano corrente | mês corrente e anterior, sem sair do ano (em janeiro, só janeiro) |
| `incremental` | ano já fechado | novembro e dezembro, os últimos a receber lançamentos atrasados |
| `completo` | qualquer | os 12 meses: reprocessamento, glosas antigas, troca de partido |
| qualquer | ano futuro | erro de parâmetro |

- **Uma consulta por deputado.** A API aceita o filtro repetido (`&mes=11&mes=12`) e o link `next`
  preserva os dois; o `X-Total-Count` vale para os meses pedidos e continua conferido deputado a
  deputado. O `extract` também falha se vier item de mês não pedido.
- **Status só de quem tem despesa.** `/deputados/{id}` só é consultado para deputados com itens nos
  meses pedidos. O `completo` grava o status num cache do volume (`landing/cache/`, fora da pasta lida
  pelo Auto Loader); o `incremental` reaproveita esse cache e só consulta quem falta nele. Assim os
  meses recentes ficam com o mesmo partido e UF dos antigos, e uma troca de partido entra no próximo
  `completo`, em todos os meses de uma vez.
- **Landing.** Só as pastas dos meses consultados são reavaliadas; o hash decide se grava arquivo novo.
- No ano corrente, rode o `completo` de tempos em tempos (ex.: semanal) e, em janeiro, um
  `incremental` do ano anterior para pegar dezembro.

## Landing versionada por conteúdo

Os registros de cada mês são ordenados (a ordem das threads varia) e recebem um sha256. Se a pasta do
mês já tem um arquivo com o mesmo hash, nada é gravado; senão, grava-se um **novo**
`cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json`. Motivo: o Auto Loader
(`cloudFiles.allowOverwrites = false`, o padrão) ignora arquivo sobrescrito, então uma correção da
Câmara nunca chegaria à Bronze. Com arquivo novo, chega; a Silver deduplica pela chave, mantendo o
maior `ingest_at`, e o `MERGE` atualiza só o que mudou.

## Sinal do valor líquido

Na API, o `valorLiquido` vem com o **sinal trocado nos reembolsos** (documento de R$ 190, líquido −190).
A separação é exata por tipo de despesa:

| Relação na API (2025) | Itens | Tipos |
|---|---:|---|
| `valorLiquido = -(valorDocumento - valorGlosa)` | 169.431 | reembolsos: combustível, divulgação, escritório, telefonia, ... |
| `valorLiquido = valorDocumento - valorGlosa` | 66.074 | passagens SIGEPA e RPA, missão oficial, auxílio-moradia |
| outro (reembolso parcial) | 220 | líquido menor que o documento |

A Silver guarda o original em `valor_liquido_api` e calcula `valor_liquido` invertendo o sinal fora dos
4 tipos de `TIPOS_SINAL_DIRETO`. O arquivo anual da Câmara confirma: nele os reembolsos são positivos.

## Grão, chave e versão da Silver

**Grão:** 1 linha = 1 lançamento (documento ou parcela) de um deputado; estornos são lançamentos próprios.

**Chave:** a API não tem chave única. Grupos repetidos nos 235.725 itens de 2025:

| Chave candidata | Grupos repetidos |
|---|---:|
| `id_deputado, codDocumento` | 13.818 |
| + `parcela` | 13.816 |
| + `numDocumento, mes, codLote` | 12.269 |
| + `valorDocumento` | 114 |
| + `valorLiquido` | 43 |
| + `dataDocumento, tipoDespesa, cnpjCpfFornecedor` | 43 |

Os 43 grupos finais são **cópias idênticas** (44 passagens SIGEPA que a API devolve duas vezes),
descartadas na deduplicação. Sem o valor nada é único: um bilhete tem emissão (+) e estorno (−) no
mesmo mês e parcela. Chave adotada: os 11 campos de `CAMPOS_CHAVE`, gravados como
`chave_despesa = sha2-256(...)`.

**Versão:** o `MERGE` só faz `UPDATE` quando muda `valor_glosa`, `url_documento`, `nome_parlamentar`,
`sigla_partido`, `sigla_uf` ou uma flag de DQ (comparação null-safe `<=>`).

## Data quality (antes do MERGE)

| Regra | Verificação | Ação | Violações (2025) |
|---|---|---|---:|
| R1 | `chave_despesa` não nula e única no lote | **falha o Job** | 0 |
| R2 | `data_emissao` não futura, ano em `[ano-1, ano]`; nula só em TELEFONIA e AUXÍLIO-MORADIA | marca `dq_data_suspeita` | 855 |
| R3 | `valor_liquido` entre −50.000 e 200.000 | marca `dq_valor_atipico` | 0 |
| R4 | CNPJ/CPF com 11 ou 14 dígitos, quando preenchido | marca `dq_documento_invalido` | 0 |

As 855 da R2 são documentos datados de 2026 em competências de 2025; os 8.675 itens sem data são
exatamente TELEFONIA (7.841) e auxílio-moradia (834). R3: o máximo real é R$ 140.000 (divulgação).
As flags marcam, não excluem; as contagens de cada execução ficam em `silver.dq_resultados`.

## Outras

- **Partido e UF** vêm do último status do deputado: quem trocou de partido aparece no atual.
- **Escopo:** os 21 tipos de despesa, inclusive 7.841 linhas de TELEFONIA com `codDocumento = 0`.
- **Estornos** (13.630) ficam como `is_estorno` e abatem o gasto do grupo na Gold.
- **`""` → `null`:** a Bronze guarda tudo como string; a Silver aplica `nullif(trim(x), '')` antes do `try_cast`.
- **Bronze em tabela única** para todos os anos; o recorte é o `ano` (pasta, checkpoint, filtro) e a
  rastreabilidade fica em `source_file`.
- **Catálogo como parâmetro** (`catalogo` no bundle, no Job, nos notebooks e no painel).
- **Gold sem corte de top N**, para que Σ Gold = Σ Silver; quem consome filtra `ranking_no_tipo <= 10`.
