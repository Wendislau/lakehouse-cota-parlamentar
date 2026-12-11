# Raio-X da Cota Parlamentar

**Lakehouse no Databricks com a API REST de Dados Abertos da Câmara dos Deputados: da API paginada aos KPIs, com contrato, qualidade e conferência em cada camada.**

[![CI](https://github.com/Wendislau/lakehouse-cota-parlamentar/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Wendislau/lakehouse-cota-parlamentar/actions/workflows/ci.yml)
![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Unity%20Catalog-00ADD4?logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-PySpark-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Databricks%20SQL-4479A1?logo=databricks&logoColor=white)

> **Como os deputados usam a cota parlamentar: em que tipos de despesa, com quais fornecedores
> e como isso varia por partido e por UF ao longo do ano?**

[Painel](#painel-no-databricks) · [A fonte](#a-fonte-api-rest-paginada) · [Arquitetura](#arquitetura) · [Decisões](#decisões) · [Conferências](#conferências) · [Qualidade de código](#qualidade-de-código) · [Execuções](#execuções-no-databricks) · [Como rodar](#como-rodar) · [Evidências](#evidências)

## O que os dados mostram (2025)

A Cota para o Exercício da Atividade Parlamentar (CEAP) reembolsa despesas como passagens,
divulgação, combustível e escritório. O valor máximo mensal depende da UF do deputado.

- **R$ 264,2 milhões em 235.681 lançamentos** de 562 deputados.
- **Divulgação da atividade parlamentar é 39% de tudo:** R$ 101,9 mi, mais que o dobro do segundo
  colocado, as passagens aéreas emitidas pela Câmara (SIGEPA, R$ 48,3 mi).
- **Três companhias aéreas ficam com as passagens:** TAM, GOL e Azul somam R$ 48,3 mi
  (R$ 30,3 + 10,8 + 7,2 mi).
- **Os 5 maiores gastos individuais são da Região Norte** (RR e AC), entre R$ 629 mil e R$ 646 mil.
  A cota é maior nesses estados, porque o teto inclui o custo das passagens até Brasília.
  Na média por deputado, RR (R$ 621 mil) e AC (R$ 615 mil) lideram, mas o AP, também do Norte,
  tem a menor média do país (R$ 317 mil): teto maior não garante gasto maior.

**Pontos de atenção** (padrões, não irregularidades; página 3 do painel):

- **A divulgação salta em dezembro:** R$ 11,0 mi, 33% acima da média de janeiro a novembro
  (R$ 8,3 mi), num mês de recesso em que o gasto total não sobe.
- **58% da divulgação está em valores redondos**, múltiplos exatos de R$ 1.000 (R$ 59,2 mi), padrão de
  contrato mensal fixo com agência. R$ 1.000 é o valor que mais se repete (1.449 notas).
- **Em 200 dos 562 deputados (36%), um só fornecedor leva 30% ou mais do gasto anual.** Entre os
  deputados com R$ 100 mil ou mais no ano, a concentração chega a 91%.
- **As big techs recebem pouco:** Facebook/Meta e Google somam R$ 3,3 mi; o grosso da divulgação vai
  para agências. Outros números: R$ 1,0 mi glosados; 19% dos documentos de combustível emitidos no
  fim de semana (1 em cada 5); R$ 8,1 mi de escritório pagos a pessoas físicas.

## Painel no Databricks

Painel AI/BI "Raio-X da Cota Parlamentar · Painel", com 3 páginas sobre as tabelas Gold, versionado
no bundle ([`dashboards/cota_parlamentar.lvdash.json`](dashboards/cota_parlamentar.lvdash.json)).

**Convenções:** azul = valor, laranja = destaque, cinza = "Outros". Os títulos são neutros e seguem
os filtros; os números do país ficam no subtítulo, depois de "Brasil:" (ou "Brasil, sem filtros:").

### Página 1 · Visão geral

*Quanto se gasta, em quê, quando e por quem?* Base: `gold.gasto_detalhado`.

**Filtros:** UF, Partido, Deputado, Tipo de despesa e Mês, valendo para todos os números e gráficos da página.

| Widget | O que mostra |
|---|---|
| 5 indicadores | total reembolsado, lançamentos, deputados com despesa, gasto médio por deputado e fornecedores distintos |
| 3 manchetes | os achados do ano todo, sem filtros: divulgação é 39%, TAM/GOL/Azul nas passagens, top 5 do Norte |
| Gasto por tipo de despesa | os 8 maiores tipos e "Outros"; divulgação em laranja |
| Gasto por mês | valor líquido por mês de competência |
| Gasto por partido | os 10 maiores partidos e "Outros" |
| Gasto médio por deputado, por UF | valor dividido pelos deputados com gasto na UF; Região Norte em laranja |

**Exemplos:** escolha um deputado para ver o perfil de gasto dele mês a mês; filtre *Combustíveis* e
compare PE com SP no gráfico por partido.

![Página 1: indicadores, gasto por tipo e por mês](docs/evidencias/dashboard_visao_geral.png)

![Página 1: gasto por partido e gasto médio por deputado por UF](docs/evidencias/dashboard_partidos_uf.png)

### Página 2 · Fornecedores e deputados

*Quem recebe e quem gasta em cada tipo de despesa?* Base: `gold.gasto_detalhado`,
`gold.fornecedores_por_tipo` (nomes) e `gold.ranking_deputados` (posição no ano).

**Filtros:** Tipo de despesa (um por vez; começa em Divulgação), UF, Partido e Deputado, valendo para
as duas tabelas. A soma das duas tabelas é sempre igual.

| Widget | O que mostra |
|---|---|
| Fornecedores pagos pelos deputados da seleção | uma linha por fornecedor × deputado, com CNPJ/CPF, lançamentos e valor, do maior para o menor |
| Ranking de deputados no tipo selecionado | "# no tipo" (posição nacional dentro do tipo), valor no tipo e "Posição no ano" (no gasto total, todos os tipos) |

**Exemplos:** escolha *Locação de veículos*, PE e PL para ver quais locadoras atendem esses deputados;
escolha um deputado para listar todos os fornecedores dele no tipo.

![Página 2: fornecedores e ranking, filtrados por tipo, UF, partido e deputado](docs/evidencias/dashboard_fornecedores_deputados.png)

### Página 3 · Pontos de atenção

*Onde o gasto foge do padrão?* São **padrões, não irregularidades**. Base: `gold.divulgacao_mensal`,
`gold.divulgacao_valores`, `gold.concentracao_fornecedor` e `gold.combustivel_dia_semana`.

**Filtros:** UF, Partido e Deputado. Os indicadores e os gráficos seguem a seleção; as frases "Brasil:"
e os 3 blocos de números descrevem o país todo.

| Widget | O que mostra |
|---|---|
| % da divulgação em valores redondos | parte do valor em múltiplos exatos de R$ 1.000 (Brasil: 58%) |
| Gasto no maior fornecedor | média, entre os deputados da seleção, da % do gasto anual que vai para um só fornecedor (Brasil: 30%) |
| Notas de combustível de sábado ou domingo | % das notas emitidas no fim de semana (Brasil: 19%) |
| Divulgação de dezembro vs. média jan–nov | diferença em reais; negativo = abaixo da média (Brasil: +R$ 2,7 mi) |
| Notas redondas por faixa de valor | quantas notas de divulgação em múltiplos de R$ 1.000, de R$ 1 mil a R$ 50 mil ou mais |
| Deputados pela % no maior fornecedor | deputados por faixa de 10 pontos; 30% ou mais em laranja |
| Combustível por dia da semana | notas por dia de emissão; sábado e domingo em laranja |
| Divulgação por mês | valor por mês; dezembro, mês de recesso, em laranja |
| 3 blocos de números | R$ 1,0 mi glosados, R$ 8,1 mi de escritório pagos a pessoas físicas, R$ 3,3 mi para Meta e Google |
| Dependência do maior fornecedor | deputados com R$ 100 mil ou mais no ano, do mais concentrado para o menos |

**Exemplos:** escolha um deputado e compare os indicadores dele com as frases "Brasil:"; filtre um
partido para ver se a divulgação dele também sobe em dezembro.

![Página 3: pontos de atenção, sem filtros](docs/evidencias/dashboard_pontos_atencao.png)

![Página 3: filtrada por uma deputada; indicadores e gráficos seguem a seleção](docs/evidencias/dashboard_pontos_atencao_deputado.png)
---

## A fonte: API REST paginada

| | |
|---|---|
| Publicador | Câmara dos Deputados, [Dados Abertos](https://dadosabertos.camara.leg.br/swagger/api.html) |
| Base | `https://dadosabertos.camara.leg.br/api/v2` (JSON, pública, **sem chave**) |
| Deputados | `GET /deputados?idLegislatura=57&itens=100` → 879 registros em 9 páginas, 649 deputados distintos |
| Status do deputado | `GET /deputados/{id}` → nome, partido e UF do último status |
| Despesas | `GET /deputados/{id}/despesas?ano={ano}&itens=100` → 235.725 itens em 2.731 páginas (2025) |
| Limite e paginação | no máximo **100 itens por página** (pedir `itens=1000` devolve 100); links `next`/`last`; total no cabeçalho `X-Total-Count` |
| Fatia natural | `ano`, parâmetro do Job, dos notebooks e da Bronze |

O `01_extract` faz **3.389 requisições** por execução, 8 em paralelo (`ThreadPoolExecutor`), com
timeout e nova tentativa com espera crescente em 429, 5xx e respostas interrompidas. A extração
leva cerca de 5 minutos. Para cada deputado, soma o `X-Total-Count` e confere com os itens recebidos.

O repositório **não contém nenhuma credencial**. A API não exige chave, então nenhum segredo foi
necessário. Se exigisse, a chave ficaria num secret scope do Databricks e seria lida com
`dbutils.secrets.get`, nunca no notebook nem no repositório. A autenticação no Databricks fica no
perfil local da CLI (`~/.databrickscfg`), e o estado de deploy (`.databricks/`) está no `.gitignore`.

**Lideranças partidárias.** A rota de despesas é por deputado, e as lideranças (ex.: *Liderança do
PT*) não são deputados: as despesas delas não vêm pela API. O arquivo anual da Câmara
(`Ano-{ano}.json.zip`), usado na primeira versão deste projeto, as trazia (937 lançamentos,
R$ 1,1 mi em 2025).

## Arquitetura

```mermaid
flowchart LR
    API["🏛️ Câmara dos Deputados<br/>API REST Dados Abertos<br/><i>/deputados · /despesas<br/>100 itens por página</i>"]

    subgraph ORQ["⚙️ Databricks Job · Asset Bundle · parâmetros ano e catalogo"]
        direction LR

        subgraph LND["📥 Landing · volume"]
            L1["cota/ano=2025/mes=01..12<br/>JSON Lines, conteúdo intacto"]
            C1{{"✔ Σ X-Total-Count = Landing<br/>235.725 registros"}}
        end

        subgraph BRZ["🥉 Bronze · camara_api.bronze"]
            B1["cota_raw<br/>Auto Loader + checkpoint<br/>+ ingest_at, source_file"]
        end

        subgraph SLV["🥈 Silver · camara_api.silver"]
            S1["despesas<br/>contrato · tipos · COMMENT<br/>1 linha = 1 lançamento"]
            DQ{{"🛡️ Data Quality<br/>chave única · data válida<br/>valor plausível · CNPJ/CPF"}}
            MG{{"🔁 MERGE por chave + versão<br/>2ª execução = 0 linhas"}}
        end

        subgraph GLD["🥇 Gold · camara_api.gold"]
            G1["gasto_partido_uf_mes"]
            G2["fornecedores_por_tipo"]
            G3["ranking_deputados"]
            G4["gasto_detalhado"]
            G5["+4 Golds dos pontos de atenção<br/><i>concentração · divulgação · combustível</i>"]
            C3{{"✔ Σ Gold = Σ Silver"}}
        end
    end

    BI["📊 Painel AI/BI<br/>Como os deputados usam a cota?"]

    API -- "01_extract (paginado, 8 threads)" --> L1
    L1 --> C1
    L1 -- "02_bronze" --> B1
    B1 -- "03_silver" --> DQ
    DQ --> MG
    MG --> S1
    S1 -- "04_gold" --> G1
    S1 -- "04_gold" --> G2
    S1 -- "04_gold" --> G3
    S1 -- "04_gold" --> G4
    G1 --> C3
    G2 --> C3
    G3 --> C3
    G4 --> C3
    S1 -- "04_gold" --> G5
    G5 --> C3
    C3 --> BI

    GIT[("🐙 GitHub<br/>develop → PR → main")] -. "Git folder + bundle deploy" .-> ORQ

    classDef src fill:#1f2937,stroke:#111827,color:#ffffff
    classDef landing fill:#e0f2fe,stroke:#0284c7,color:#0c4a6e
    classDef bronze fill:#f6e0c8,stroke:#b45309,color:#5b2d0a
    classDef silver fill:#eef1f5,stroke:#64748b,color:#1e293b
    classDef gold fill:#fef3c7,stroke:#d4a017,color:#713f12
    classDef check fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef biz fill:#ede9fe,stroke:#7c3aed,color:#3b0764
    classDef git fill:#f3f4f6,stroke:#6b7280,color:#111827

    class API src
    class L1 landing
    class B1 bronze
    class S1,MG silver
    class G1,G2,G3,G4,G5 gold
    class C1,C3,DQ check
    class BI biz
    class GIT git

    style ORQ fill:#fafafa,stroke:#94a3b8,stroke-dasharray:5 5
    style LND fill:#f0f9ff,stroke:#0284c7
    style BRZ fill:#fdf4ec,stroke:#b45309
    style SLV fill:#f8fafc,stroke:#64748b
    style GLD fill:#fffbeb,stroke:#d4a017
```

Tudo roda em **um Job do Databricks** (compute serverless), definido como código num
**Databricks Asset Bundle**. As 4 tasks são `extract → bronze → silver → gold`, e os parâmetros
`ano` (padrão `2025`) e `catalogo` (variável do bundle, padrão `camara_api`) são repassados a todas.
O agendamento diário está configurado e **pausado**.

## Estrutura do repositório

```
lakehouse-cota-parlamentar/
├── LICENSE                           # licença MIT
├── databricks.yml                    # bundle: target dev, variáveis catalogo e warehouse do painel
├── resources/
│   ├── cota_parlamentar.job.yml      # Job: 4 tasks, parâmetros ano e catalogo, tags, schedule pausado
│   └── cota_parlamentar.dashboard.yml # painel AI/BI publicado pelo bundle
├── dashboards/
│   └── cota_parlamentar.lvdash.json  # definição do painel (datasets e widgets)
├── src/
│   ├── cota_lib.py                   # lógica pura (paginação, hash, sinal, chave), coberta pelos testes
│   ├── 01_extract.py                 # API paginada → landing (JSON Lines por mês, versionado por hash) + conferência
│   ├── 02_bronze.py                  # Auto Loader → {catalogo}.bronze.cota_raw
│   ├── 03_silver.py                  # tipagem, sinal, data quality, MERGE → {catalogo}.silver.despesas
│   └── 04_gold.sql                   # KPIs + conferência Σ Gold = Σ Silver
├── tests/
│   └── test_cota_lib.py              # pytest: lógica pura, sem rede e sem Spark
├── .github/workflows/ci.yml          # ruff + pytest + gitleaks a cada push e PR
├── pyproject.toml                    # configuração do ruff e do pytest
├── requirements-dev.txt              # ruff e pytest, nas versões usadas no CI
└── docs/
    ├── arquitetura.md                # diagrama da arquitetura
    └── evidencias/
        ├── conferencias.md           # saídas reais das conferências
        ├── dashboard_*.png           # prints do painel
        └── job_run_verde.png         # print de um run completo
```

## Camadas e objetos no Unity Catalog

Catálogo **`camara_api`** (parâmetro `catalogo`):

| Camada | Objeto | Tipo | Conteúdo | Linhas (2025) |
|---|---|---|---|---|
| Landing | `bronze.landing` → `cota/ano={ano}/mes={MM}/cota_{ano}_{MM}_{carimbo}_{hash8}.json` | Volume | itens da API em JSON Lines, intactos, + dados do deputado; novo arquivo só quando o conteúdo muda | 235.725 (12 arquivos) |
| Landing | `bronze.checkpoints` → `cota/ano={ano}` | Volume | checkpoint e schema do Auto Loader | n/a |
| 🥉 Bronze | `bronze.cota_raw` | Delta | registros crus (tudo string) + `ingest_at`, `source_file`, `_rescued_data` | 235.725 |
| 🥈 Silver | `silver.despesas` | Delta | 1 linha = 1 lançamento, 29 colunas tipadas e comentadas, flags de DQ | 235.681 |
| 🥈 Silver | `silver.dq_resultados` | Delta | violações por regra, a cada execução | 4 por execução |
| 🥇 Gold | `gold.gasto_partido_uf_mes` | Delta | gasto por partido, UF e mês | 2.617 |
| 🥇 Gold | `gold.fornecedores_por_tipo` | Delta | fornecedores por tipo de despesa, com ranking | 22.516 |
| 🥇 Gold | `gold.ranking_deputados` | Delta | ranking anual de deputados | 562 |
| 🥇 Gold | `gold.gasto_detalhado` | Delta | base do painel: mês × partido × UF × tipo × deputado × fornecedor | 127.651 |
| 🥇 Gold | `gold.concentracao_fornecedor` | Delta | deputado × fornecedor, com % do gasto anual do deputado | 44.340 |
| 🥇 Gold | `gold.divulgacao_mensal` | Delta | divulgação por mês e deputado, com a parte em valores redondos | 5.446 |
| 🥇 Gold | `gold.divulgacao_valores` | Delta | divulgação por deputado e valor exato do lançamento | 5.532 |
| 🥇 Gold | `gold.combustivel_dia_semana` | Delta | combustível por deputado e dia da semana da emissão | 3.324 |

Todas as tabelas Silver e Gold têm `COMMENT` na tabela e em **todas** as colunas.

## Decisões

**Fonte: API REST paginada.** O mesmo portal publica um arquivo anual (`Ano-{ano}.json.zip`, 1
download de 8,8 MB), e a primeira versão do projeto usava esse arquivo. A extração passou para a
API para exercitar o que ela exige: listar deputados, paginar de 100 em 100, seguir o link `next`,
conferir o `X-Total-Count` e tratar falhas de rede. Antes da troca, uma conferência comparou os dois
em 10 deputados: os 4.084 documentos do arquivo estavam todos na API, com o mesmo valor. A API
tinha, além disso, passagens SIGEPA com id em formato GUID que o arquivo não traz.

**Sinal do valor líquido.** Na API, o `valorLiquido` vem **com o sinal trocado nos reembolsos**
(documento de R$ 190, líquido -190). A separação é exata por tipo de despesa:

| Relação na API (2025) | Itens | Tipos |
|---|---:|---|
| `valorLiquido = -(valorDocumento - valorGlosa)` | 169.431 | reembolsos: combustível, divulgação, escritório, telefonia, ... |
| `valorLiquido = valorDocumento - valorGlosa` | 66.074 | passagens SIGEPA e RPA, missão oficial, auxílio-moradia |
| outro (reembolso parcial) | 220 | líquido menor que o documento |

A Silver guarda o valor original em `valor_liquido_api` e calcula `valor_liquido` invertendo o sinal
fora dos 4 tipos de sinal direto. O arquivo anual da Câmara confirma a convenção: nele, os
reembolsos têm líquido positivo.

**Grão da Silver.** Uma linha corresponde a um lançamento de despesa: um documento (ou parcela de
documento) de um deputado, como a API publica. Estornos são lançamentos próprios.

**Chave de 11 campos.** A API não tem chave única. Testes de unicidade nos 235.725 itens de 2025:

| Chave candidata | Grupos repetidos |
|---|---:|
| `id_deputado, codDocumento` | 13.818 |
| + `parcela` | 13.816 |
| + `numDocumento, mes, codLote` | 12.269 |
| + `valorDocumento` | 114 |
| + `valorLiquido` | 43 |
| + `dataDocumento, tipoDespesa, cnpjCpfFornecedor` | 43 |

Os 43 grupos que sobram são **cópias idênticas**: os 44 itens repetidos têm todos os campos iguais e
são passagens SIGEPA que a API devolve duas vezes. A deduplicação da Silver os descarta. Nenhuma
combinação sem o valor é única, porque um mesmo bilhete tem emissão (+) e estorno (−) no mesmo mês e
parcela. A fonte funciona como um **livro-caixa**: correções viram lançamentos novos. A chave adotada é
`id_deputado, id_documento, num_documento, parcela, mes, lote, valor_documento, valor_liquido_api,
data_emissao, tipo_despesa, cnpj_cpf_fornecedor`, gravada como `chave_despesa = sha2-256(...)`.

**Versão.** As colunas de versão cobrem o que pode mudar num mesmo lançamento: `valor_glosa`,
`url_documento`, `nome_parlamentar`, `sigla_partido`, `sigla_uf` e as flags de DQ. O `MERGE` só faz
`UPDATE` quando alguma delas muda, com comparação null-safe `<=>`.

**Partido e UF.** A despesa não traz o partido. Ele vem do **último status** do deputado
(`/deputados/{id}`). Quem trocou de partido no ano aparece no partido atual.

**Landing versionada por conteúdo.** O `01_extract` ordena os registros de cada mês (a ordem das
threads varia) e calcula o sha256 do conteúdo. Se já existe na pasta um arquivo com o mesmo hash,
nada é gravado. Se o conteúdo mudou, grava um **novo** arquivo
`cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json`, sem sobrescrever o anterior. Motivo: o Auto Loader
(`cloudFiles.allowOverwrites = false`, o padrão) ignora arquivo sobrescrito, então uma correção da
Câmara nunca chegaria à Bronze. Com um arquivo novo, ela chega: a Silver deduplica pela chave,
mantendo o maior `ingest_at`, e o `MERGE` atualiza só o que mudou.

**Catálogo como parâmetro.** O catálogo é a variável `catalogo` do bundle, repassada ao Job, aos
notebooks e ao painel (`dataset_catalog`). O SQL da Gold usa `USE CATALOG IDENTIFIER(:catalogo)`.
A versão anterior, com o arquivo anual, continua intacta no catálogo `camara`.

**Bronze em tabela única.** O recorte é o `ano`. Dele derivam a pasta da landing, o checkpoint do
Auto Loader e o filtro aplicado na Silver e na Gold. Todos os anos vão para `bronze.cota_raw`, e a
rastreabilidade fica na coluna `source_file`.

**Escopo.** Entram todos os 21 tipos de despesa, sem filtro. As 7.841 linhas de TELEFONIA com
`codDocumento = 0` também entram, porque são lançamentos legítimos (ramais).

**Estornos.** Os 13.630 lançamentos com valor líquido negativo ficam marcados como `is_estorno` e,
na Gold, abatem o gasto do grupo em que caem.

**`""` → `null`.** A Bronze guarda tudo como string. Na Silver, todo texto passa por
`nullif(trim(x), '')` antes do `try_cast`/`try_to_timestamp`. O CNPJ/CPF fica só com os dígitos.

**Auto Loader com `availableNow`.** A Bronze lê a landing em modo streaming incremental e para quando
não há mais arquivos novos. O checkpoint garante que reexecutar não duplica.

**Data quality, avaliada antes do MERGE:**

| Regra | Verificação | Ação | Violações (2025) |
|---|---|---|---|
| R1 | `chave_despesa` não nula e única no lote | **falha o Job** | 0 |
| R2 | `data_emissao` não futura, ano em `[ano-1, ano]`; nula só em TELEFONIA e AUXÍLIO-MORADIA | marca `dq_data_suspeita` | 855 |
| R3 | `valor_liquido` entre −50.000 e 200.000 | marca `dq_valor_atipico` | 0 |
| R4 | CNPJ/CPF com 11 ou 14 dígitos, quando preenchido | marca `dq_documento_invalido` | 0 |

- **R2:** as 855 violações são documentos datados de 2026 em competências de 2025. Os 8.675 itens
  sem data são exatamente TELEFONIA (7.841) e auxílio-moradia (834), que não têm documento fiscal
  com data de emissão.
- **R3:** valor líquido entre −R$ 5.942,66 e R$ 140.000 (mediana R$ 266,54). Os valores altos vêm de
  *Divulgação da atividade parlamentar*.
- As flags **marcam, não excluem**. As contagens de cada execução ficam em `silver.dq_resultados`.

**Gold.** Inclui todas as linhas da Silver, com estornos e linhas marcadas. `fornecedores_por_tipo`
não corta top N, para que a soma bata com a Silver. Quem consome filtra `ranking_no_tipo <= 10`.

## Conferências

| Conferência | Esperado | Obtido | |
|---|---|---|---|
| Itens recebidos × `X-Total-Count`, por deputado (649) | iguais | 649 de 649 · Σ 235.725 | ✔ |
| Landing × API | 235.725 | 235.725 | ✔ |
| Bronze × Landing | 235.725 | 235.725 | ✔ |
| Landing na reexecução (mesmo conteúdo) | 0 arquivos novos | 0 arquivos novos | ✔ |
| Bronze na 2ª execução (checkpoint) | +0 linhas | +0 linhas | ✔ |
| Silver × Bronze deduplicada (44 cópias idênticas) | 235.681 | 235.681 | ✔ |
| MERGE na 1ª execução | 235.681 inseridas | 235.681 inseridas, 0 atualizadas | ✔ |
| MERGE na 2ª execução | 0 linhas | 0 inseridas, 0 atualizadas | ✔ |
| Σ `gasto_partido_uf_mes` × Silver | R$ 264.174.220,35 · 235.681 | R$ 264.174.220,35 · 235.681 | ✔ |
| Σ `fornecedores_por_tipo` × Silver | R$ 264.174.220,35 · 235.681 | R$ 264.174.220,35 · 235.681 | ✔ |
| Σ `ranking_deputados` × Silver | R$ 264.174.220,35 · 235.681 | R$ 264.174.220,35 · 235.681 | ✔ |
| Σ `gasto_detalhado` × Silver | R$ 264.174.220,35 · 235.681 | R$ 264.174.220,35 · 235.681 | ✔ |
| Σ `concentracao_fornecedor` × Silver | R$ 264.174.220,35 · 235.681 | R$ 264.174.220,35 · 235.681 | ✔ |
| Σ `divulgacao_mensal` × Silver (só divulgação) | R$ 101.871.227,10 | R$ 101.871.227,10 | ✔ |
| Σ `divulgacao_valores` × Silver (só divulgação) | R$ 101.871.227,10 | R$ 101.871.227,10 | ✔ |
| Σ `combustivel_dia_semana` × Silver (só combustível) | R$ 22.393.005,21 · 71.158 | R$ 22.393.005,21 · 71.158 | ✔ |

As conferências são `assert` no código: se alguma falhar, a task falha e o Job fica vermelho.
As saídas completas estão em [`docs/evidencias/conferencias.md`](docs/evidencias/conferencias.md).

## Qualidade de código

Duas camadas de verificação:

| Onde | O que roda | Quando |
|---|---|---|
| GitHub Actions ([`ci.yml`](.github/workflows/ci.yml)) | `ruff check` e `ruff format --check` (lint e formatação) | a cada push e PR em `develop` e `main` |
| GitHub Actions | `pytest`: 44 testes da lógica pura, sem rede e sem Spark ([`tests/`](tests/test_cota_lib.py)) | idem |
| GitHub Actions | `gitleaks`: varredura de segredos em todo o histórico do Git | idem |
| Databricks Job | data quality R1–R4 e as conferências entre camadas (`assert`) | a cada execução do Job |

O workflow também pode ser disparado à mão (aba *Actions* → *CI* → *Run workflow*). Execuções no GitHub,
com os 3 jobs verdes (44 testes, lint limpo, nenhum segredo no histórico):
[`48890985987`](https://github.com/Wendislau/lakehouse-cota-parlamentar/actions/runs/48890985987) na `main` e
[`48891243271`](https://github.com/Wendislau/lakehouse-cota-parlamentar/actions/runs/48891243271) na `develop`.
O GitHub só passou a reconhecer o workflow depois que ele chegou à branch padrão (`main`).

A lógica pura fica em [`src/cota_lib.py`](src/cota_lib.py): paginação seguindo `next`, legislaturas
do ano, ordenação e hash da landing, sinal do `valorLiquido`, campos da chave, valores redondos,
faixas de concentração e dia da semana. Os notebooks `01_extract` e `03_silver` importam dela, e os
testes cobrem cada função: por exemplo, a paginação contra uma API simulada (inclusive com
`X-Total-Count` divergente) e a inversão de sinal por tipo de despesa.

O `databricks bundle validate` **não** roda no CI: exigiria um token do Databricks guardado como
secret no GitHub, e o projeto não mantém credenciais fora do perfil local da CLI. Ele roda localmente
antes de cada deploy.

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check . && pytest
```

## Execuções no Databricks

Execuções do Job `Raio-X da Cota Parlamentar · Lakehouse` com a API como fonte, em 11/12/2026,
no catálogo `camara_api`:

| Evidência | 1ª carga<br>`68500113230954` | Replay<br>`467518396127990` |
|---|---:|---:|
| Tasks com sucesso | 4/4 | 4/4 |
| Duração total | 7 min 17 s | 6 min 28 s |
| `extract` (requisições à API) | 5 min 8 s (3.389) | 4 min 49 s (3.389) |
| Itens da API = Σ `X-Total-Count` | 235.725 | 235.725 |
| Arquivos novos na landing | 12 | 0 |
| Linhas novas na Bronze | 235.725 | 0 |
| Silver: linhas inseridas | 235.681 | 0 |
| Silver: linhas atualizadas | 0 | 0 |
| Conferência Gold = Silver | ✔ | ✔ |

A versão anterior, com o arquivo anual como fonte, rodou no catálogo `camara` (runs
`806330766534840`, `819240013381159` e `79198660256782`, todos verdes, com replays de 0 linhas). O
histórico está em [`docs/evidencias/conferencias.md`](docs/evidencias/conferencias.md).

## Como rodar

Roteiro reproduzido do zero em 11/12/2026: clone limpo, catálogo novo (`camara_teste`), run
`612099069740603` verde em 8 min 25 s, com os mesmos números (Bronze 235.725, Silver 235.681,
Gold = Silver = R$ 264.174.220,35) e as 8 Golds criadas.

**Pré-requisitos**

- Uma conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition). Ele já vem com
  o SQL Warehouse **Serverless Starter Warehouse**, que o painel usa.
- A [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html). O projeto foi testado com a
  **v1.31.0**; use essa ou uma mais nova (o recurso de painel com `dataset_catalog` não existe nas versões antigas).
- Git. Python 3.10+ só é necessário para os testes locais.

**1. Autenticar e clonar**

```bash
# abre o navegador; o token fica no ~/.databrickscfg, fora do repositório
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile dev

git clone https://github.com/Wendislau/lakehouse-cota-parlamentar.git
cd lakehouse-cota-parlamentar
```

**2. Apontar o bundle para o seu workspace**

Em `databricks.yml`, troque `targets.dev.workspace.host` pelo endereço do seu workspace. A CLI escolhe
o perfil do `~/.databrickscfg` cujo host bate com esse endereço; se nenhum bater, o `validate` falha
pedindo autenticação. Com mais de um perfil para o mesmo host, escolha com `-p dev` (ou
`export DATABRICKS_CONFIG_PROFILE=dev`).

Se o seu warehouse tiver outro nome, troque `Serverless Starter Warehouse` em
`variables.warehouse_dashboard.lookup.warehouse`, no mesmo arquivo. Por ser um lookup, ele não se
troca com `--var`.

**3. Validar, publicar e rodar**

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run      -t dev cota_parlamentar
```

O primeiro notebook cria sozinho o catálogo, os schemas `bronze`, `silver` e `gold` e os volumes. O run
leva de 7 a 9 minutos, a maior parte na paginação da API.

**4. Onde ver o resultado**

O modo `development` prefixa os nomes com `[dev <seu usuário>]`:

- **Job:** em *Jobs & Pipelines*, "[dev …] Raio-X da Cota Parlamentar · Lakehouse".
- **Painel:** em *Dashboards*, "[dev …] Raio-X da Cota Parlamentar · Painel". Ele só mostra dados
  depois do primeiro run do Job.

`databricks bundle summary -t dev` mostra os links diretos dos dois.

**Outro catálogo ou outro ano**

```bash
# outro catálogo: o Job e o painel passam a usar o catálogo informado
databricks bundle deploy -t dev --var catalogo=meu_catalogo
databricks bundle run    -t dev cota_parlamentar --var catalogo=meu_catalogo

# outro ano, só nesta execução
databricks bundle run -t dev cota_parlamentar --params ano=2024
```

O catálogo vai no `deploy` porque o painel também depende dele. Um `deploy` sem `--var` volta ao
padrão `camara_api`. Cada notebook também tem os widgets `ano` e `catalogo` para rodar isoladamente.

**Testes locais**

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check . && pytest
```

## Evidências

- [`docs/evidencias/conferencias.md`](docs/evidencias/conferencias.md): saídas reais das contagens,
  métricas dos MERGEs, histórico das tabelas, `dq_resultados` e totais Gold × Silver.
- [`dashboards/cota_parlamentar.lvdash.json`](dashboards/cota_parlamentar.lvdash.json): definição do
  painel AI/BI, publicada pelo bundle (`resources/cota_parlamentar.dashboard.yml`).
- Prints do painel: em [Painel no Databricks](#painel-no-databricks), um por página.

- Replay do Job com a API como fonte (run `467518396127990`), as 4 tasks verdes:

![Run do Job verde](docs/evidencias/job_run_verde.png)

## Próximos passos

- **Partido na data da despesa**: cruzar com o histórico de filiação do deputado
  (`/deputados/{id}/historico`) em vez de usar o último status.
- **Specs com critérios de aceite** por camada, ligando cada critério a um teste ou a uma execução.
- **Reprodução sem Databricks**: exportar as Golds para CSV e versionar um script que refaça os KPIs localmente.
- **Mais anos**: rodar o Job com `ano=2023` e `ano=2024` para comparar a evolução entre legislaturas.
