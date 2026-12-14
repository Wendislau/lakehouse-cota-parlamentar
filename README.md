# Raio-X da Cota Parlamentar

Lakehouse no Databricks que leva a API REST de Dados Abertos da Câmara dos Deputados até KPIs no
painel, com conferência em cada camada.

[![CI](https://github.com/Wendislau/lakehouse-cota-parlamentar/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Wendislau/lakehouse-cota-parlamentar/actions/workflows/ci.yml)

## A pergunta

> **Como os deputados usam a cota parlamentar (CEAP): em que tipos de despesa, com quais fornecedores
> e como isso varia por partido e por UF ao longo do ano?**

Fonte: `https://dadosabertos.camara.leg.br/api/v2`, pública e sem chave. `/deputados` e
`/deputados/{id}/despesas`, 100 itens por página, total no cabeçalho `X-Total-Count`.
Achados em [docs/insights.md](docs/insights.md); guia do painel em [docs/painel.md](docs/painel.md).

## Arquitetura

Um Job do Databricks (serverless), definido num Asset Bundle: `extract → bronze → silver → gold`,
com os parâmetros `ano` (padrão `2025`), `catalogo` (padrão `camara_api`) e `modo` (padrão `incremental`).

| Camada | Objeto (`camara_api`) | O que faz | Linhas (2025) |
|---|---|---|---:|
| Landing | volume `bronze.landing`, `cota/ano=/mes=` | JSON Lines intactos da API; arquivo novo só quando o conteúdo do mês muda | 235.725 |
| Bronze | `bronze.cota_raw` | Auto Loader (`availableNow`), tudo string + `ingest_at`, `source_file` | 235.725 |
| Silver | `silver.despesas`, `silver.dq_resultados` | contrato tipado, 4 regras de DQ, `MERGE` por `chave_despesa` | 235.681 |
| Gold | 8 tabelas em `gold.*` | KPIs; Σ de cada Gold = Σ Silver (R$ 264.174.220,35) | — |

| Gold | Pergunta |
|---|---|
| `gasto_partido_uf_mes` | quanto cada partido e cada UF gasta, mês a mês? |
| `fornecedores_por_tipo` | quem recebe em cada tipo de despesa? |
| `ranking_deputados` | quais deputados mais usam a cota no ano? |
| `gasto_detalhado` | base do painel, com todas as dimensões para os filtros |
| `concentracao_fornecedor`, `divulgacao_mensal`, `divulgacao_valores`, `combustivel_dia_semana` | pontos de atenção: dependência de um fornecedor, divulgação em dezembro e em valores redondos, combustível no fim de semana |

## Requisito → evidência

| # | Requisito | Evidência |
|---|---|---|
| 1 | Catálogo próprio (UC, schemas, volume) | [`01_extract.py:76-80`](src/01_extract.py#L76-L80): catálogo `camara_api`, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` |
| 2 | Landing conferida contra a API | [`01_extract.py:175-178`](src/01_extract.py#L175-L178) (`X-Total-Count` = itens, deputado a deputado) e [`:301`](src/01_extract.py#L301) (API = landing); runs `607124969920297`, `70135749070786` |
| 3 | Bronze parametrizada (notebook único) | [`02_bronze.py`](src/02_bronze.py): widgets `ano`/`catalogo`, Auto Loader na linha [37](src/02_bronze.py#L37), conferência landing = Bronze na [72](src/02_bronze.py#L72) |
| 4 | Silver: contrato + gravação idempotente | [`03_silver.py:265`](src/03_silver.py#L265) (tabela com `COMMENT` em todas as colunas) e [`:323`](src/03_silver.py#L323) (`MERGE` null-safe); reexecução = 0 linhas |
| 5 | Data quality (≥3 regras, contagem, tratamento) | R1–R4 em [`03_silver.py:191-255`](src/03_silver.py#L191-L255): R1 falha o Job, R2–R4 marcam; contagens em `silver.dq_resultados` |
| 6 | Gold ≥2 tabelas, uma pergunta cada | 8 tabelas em [`04_gold.sql`](src/04_gold.sql) (tabela acima); `assert` Σ Gold = Σ Silver |
| 7 | Repo via Git folder, `databricks.yml`, commits por etapa | [`databricks.yml`](databricks.yml); histórico em `develop` com PRs para `main` |
| 8 | Job no bundle (parâmetros, `depends_on`) | [`resources/cota_parlamentar.job.yml`](resources/cota_parlamentar.job.yml): `ano`, `catalogo`, `modo`; cada task depende da anterior |
| 9 | README (API, pergunta, camadas, decisões) | este arquivo; detalhes em [docs/decisoes.md](docs/decisoes.md) |
| 10 | Chave fora do repo e do histórico | a API não exige chave; o token do Databricks fica no `~/.databrickscfg`; `gitleaks` varre o histórico no [CI](.github/workflows/ci.yml) |

Saídas completas das conferências: [docs/evidencias/conferencias.md](docs/evidencias/conferencias.md).

## Decisões

Detalhe e números em [docs/decisoes.md](docs/decisoes.md).

| Decisão | Por quê |
|---|---|
| API paginada em vez do arquivo anual | exercita paginação, `X-Total-Count` e falhas de rede; os documentos batem com o arquivo |
| Extração `incremental` por padrão | consulta só os meses que ainda recebem lançamentos; o `completo` fica para reprocessar o ano |
| Landing versionada por sha256 | o Auto Loader ignora arquivo sobrescrito; correção da Câmara vira arquivo novo |
| Sinal do `valorLiquido` invertido nos reembolsos | a API publica o líquido negativo em 169.431 reembolsos; a separação é exata por tipo |
| Chave de 11 campos (`chave_despesa`) | a API não tem chave; com menos campos sobram grupos repetidos |
| `MERGE` com colunas de versão | só atualiza quando glosa, URL, partido, UF ou flag de DQ muda: reexecução = 0 linhas |
| DQ marca em vez de excluir (exceto R1) | linha suspeita continua auditável; chave inválida quebra o contrato e para o Job |
| Partido e UF do último status | a despesa não traz partido; o status é cacheado entre `completo`s |
| Gold sem corte de top N | permite conferir Σ Gold = Σ Silver; quem consome filtra o ranking |

## Custo da extração: `incremental` × `completo`

| `modo` | Meses consultados (`ano=2025`) | Requisições à API | `extract` | Job | Run |
|---|---|---:|---:|---:|---|
| `completo` | 1 a 12 | 3.302 | 296 s | 7 min 56 s | `607124969920297` |
| `incremental` (padrão) | 11 e 12 | **745** | **72 s** | 3 min 44 s | `70135749070786` |

Os dois runs, em 14/12/2026, terminaram verdes com 0 arquivos novos na landing e `MERGE` de 0 linhas
(Bronze 235.725, Silver 235.681, Gold = Silver = R$ 264.174.220,35). Antes desta mudança, todo run
fazia 3.389 requisições. Regra dos meses (`meses_consulta` em [`src/cota_lib.py`](src/cota_lib.py)):

- **ano corrente:** mês corrente e anterior, sem sair do ano;
- **ano já fechado:** novembro e dezembro, os últimos a receber lançamentos atrasados;
- **`completo`:** os 12 meses, para glosas antigas, troca de partido ou recarga.

O `incremental` faz uma consulta paginada por deputado com `&mes=11&mes=12`, confere o `X-Total-Count`
de cada um e reaproveita o partido e a UF gravados pelo último `completo`.

## Como rodar

Requer uma conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition) e a
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v1.31.0 ou mais nova.

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile dev
git clone https://github.com/Wendislau/lakehouse-cota-parlamentar.git && cd lakehouse-cota-parlamentar
# troque targets.dev.workspace.host em databricks.yml pelo seu workspace
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run      -t dev cota_parlamentar --params modo=completo   # 1ª carga
databricks bundle run      -t dev cota_parlamentar                          # incremental
```

- O primeiro notebook cria o catálogo, os schemas e os volumes. O Job e o painel aparecem com o
  prefixo `[dev <usuário>]`; `databricks bundle summary -t dev` mostra os links.
- Outro ano: `--params ano=2024`. Outro catálogo: `--var catalogo=meu_catalogo` no `deploy` e no `run`.
- Se o warehouse não se chamar `Serverless Starter Warehouse`, ajuste `variables.warehouse_dashboard`
  em `databricks.yml`.
- Testes locais (lógica pura de [`src/cota_lib.py`](src/cota_lib.py), sem rede e sem Spark):

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check . && pytest
```
