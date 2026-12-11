# Raio-X da Cota Parlamentar

**Lakehouse no Databricks com os dados abertos da Câmara dos Deputados: da fonte oficial aos KPIs, com contrato, qualidade e conferência em cada camada.**

![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Unity%20Catalog-00ADD4?logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-PySpark-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Databricks%20SQL-4479A1?logo=databricks&logoColor=white)

> **Como os deputados usam a cota parlamentar: em que tipos de despesa, com quais fornecedores
> e como isso varia por partido e por UF ao longo do ano?**

[Painel](#painel-no-databricks) · [Arquitetura](#arquitetura) · [Decisões](#decisões) · [Conferências](#conferências) · [Execuções](#execuções-no-databricks) · [Como rodar](#como-rodar) · [Evidências](#evidências)

## O que os dados mostram (2025)

A Cota para o Exercício da Atividade Parlamentar (CEAP) reembolsa despesas como passagens,
divulgação, combustível e escritório. O valor máximo mensal depende da UF do deputado.

- **R$ 240,4 milhões em 209.097 lançamentos**, de 562 deputados e 12 lideranças partidárias.
- **Divulgação da atividade parlamentar é 42% de tudo:** R$ 102,1 mi. É mais que o dobro do segundo
  colocado, locação de veículos (R$ 41,9 mi).
- **Três companhias aéreas concentram as passagens:** TAM, GOL e Azul somam R$ 27,1 mi
  (R$ 16,4 + 6,1 + 4,7 mi).
- **Os 5 maiores gastos individuais são da Região Norte** (RR, AC e RO), em torno de R$ 600 mil cada.
  A cota é maior nesses estados, porque o teto inclui o custo das passagens até Brasília.
  Na média por deputado, AC (R$ 564 mil) e RR (R$ 560 mil) lideram, mas o AP, também do Norte,
  tem a menor média do país (R$ 290 mil): teto maior não garante gasto maior.

## Painel no Databricks

![Painel AI/BI da cota parlamentar: indicadores, gasto por tipo, por mês, por partido e por UF](docs/evidencias/dashboard_visao_geral.png)

*Painel AI/BI "Raio-X da Cota Parlamentar · Painel", versionado no bundle
([`dashboards/cota_parlamentar.lvdash.json`](dashboards/cota_parlamentar.lvdash.json)) e publicado
sobre as tabelas Gold. Filtros de UF, partido, tipo de despesa e mês valem para todos os
indicadores e gráficos. A segunda página traz o top 10 de fornecedores por tipo e o ranking de deputados.*

---

## A fonte

| | |
|---|---|
| Publicador | Câmara dos Deputados, [Dados Abertos](https://dadosabertos.camara.leg.br/) |
| Arquivo | `https://www.camara.leg.br/cotas/Ano-{ano}.json.zip`: um zip anual com `{"dados": [...]}` |
| Acesso | público, sem chave de API |
| Volume (2025) | 209.097 registros · 31 campos · zip de 8,8 MB |

O repositório **não contém nenhuma credencial**. A fonte não exige chave de API, então nenhum
segredo foi necessário. Se exigisse, a chave ficaria num secret scope do Databricks e seria lida
com `dbutils.secrets.get`, nunca no notebook nem no repositório. A autenticação no Databricks fica
no perfil local da CLI (`~/.databrickscfg`), e o estado de deploy (`.databricks/`) está no `.gitignore`.

**Por que o arquivo anual e não o endpoint paginado.** O mesmo portal oferece a API REST
`/api/v2/deputados/{id}/despesas?ano={ano}`. Testada em 11/12/2026:

- **Limite de 100 itens por página:** pedindo `itens=1000`, a resposta traz 100 itens e os links
  `next` e `last` (cabeçalho `X-Total-Count` com o total).
- **Consulta por deputado:** é preciso listar os deputados (513 em exercício, mais os suplentes que
  passaram pelo mandato) e paginar cada um. As lideranças partidárias, que também lançam despesas,
  não são deputados nessa rota.
- **Mais de 2.000 requisições** para os 209.097 lançamentos de 2025, contra **1 download de 8,8 MB**
  do arquivo anual, que é a publicação oficial do mesmo portal, em JSON e sem chave.

O arquivo anual traz o ano inteiro, lideranças incluídas, numa só requisição. A Landing guarda cada
versão pelo hash do conteúdo, então uma nova publicação do arquivo é detectada sem paginar nada.

**A API paginada entra como conferência.** Depois de gravar a Landing, o `01_extract` lista
`/deputados` (513, em 6 páginas de 100), pega os 10 primeiros por id que aparecem no arquivo e baixa
as despesas de cada um em `/deputados/{id}/despesas?ano={ano}&itens=100`, seguindo o link `next`
(53 páginas, ~43 s). Os documentos são casados por id e parcela, e o resultado fica em
`camara.bronze.conferencia_api`. Run `457029192198590`:

| Medida (10 deputados) | Resultado |
|---|---:|
| Documentos da Landing encontrados na API | 4.084 de 4.084 |
| Σ `valorDocumento` dos casados, API × Landing | iguais (até R$ 0,40 de arredondamento em 1 deputado) |
| `X-Total-Count` = itens recebidos | 10 de 10 |
| Documentos só na API com id numérico | 0 |
| Documentos só na API com id GUID | 641 |
| Casados com `valorLiquido` de sinal invertido na API | 3.317 |

Duas diferenças foram investigadas antes de escrever o assert:
- **Documentos com id em formato GUID** existem só na API. Nas amostras inspecionadas são passagens do
  SIGEPA, com lote 0, e o arquivo anual não as traz. Ficam contadas à parte.
- **O `valorLiquido` vem com sinal trocado na API** em boa parte dos documentos (ex.: documento de
  R$ 190, líquido -190). Por isso a conferência compara `valorDocumento`.

O assert reprova se faltar na API algum documento da Landing, se a API tiver documento numérico
ausente do arquivo, ou se o valor divergir além do arredondamento.

## Arquitetura

```mermaid
flowchart LR
    API["🏛️ Câmara dos Deputados<br/>Dados Abertos<br/><i>Ano-{ano}.json.zip</i>"]

    subgraph ORQ["⚙️ Databricks Job · Asset Bundle · parâmetro ano"]
        direction LR

        subgraph LND["📥 Landing · volume"]
            L1["cota/ano=2025/mes=01..12<br/>JSON Lines, conteúdo intacto"]
            C1{{"✔ Fonte = Landing<br/>209.097 registros"}}
        end

        subgraph BRZ["🥉 Bronze · camara.bronze"]
            B1["cota_raw<br/>Auto Loader + checkpoint<br/>+ ingest_at, source_file"]
        end

        subgraph SLV["🥈 Silver · camara.silver"]
            S1["despesas<br/>contrato · tipos · COMMENT<br/>1 linha = 1 lançamento"]
            DQ{{"🛡️ Data Quality<br/>chave única · data válida<br/>valor plausível · CNPJ/CPF"}}
            MG{{"🔁 MERGE por chave + versão<br/>2ª execução = 0 linhas"}}
        end

        subgraph GLD["🥇 Gold · camara.gold"]
            G1["gasto_partido_uf_mes"]
            G2["fornecedores_por_tipo"]
            C3{{"✔ Σ Gold = Σ Silver"}}
        end
    end

    BI["📊 Pergunta de negócio<br/>Como os deputados usam a cota?"]

    API -- "01_extract" --> L1
    L1 --> C1
    L1 -- "02_bronze" --> B1
    B1 -- "03_silver" --> DQ
    DQ --> MG
    MG --> S1
    S1 -- "04_gold" --> G1
    S1 -- "04_gold" --> G2
    G1 --> C3
    G2 --> C3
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
    class G1,G2 gold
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
**Databricks Asset Bundle**. As 4 tasks são `extract → bronze → silver → gold`, e o parâmetro
`ano` (padrão `2025`) é repassado a todas. O agendamento diário está configurado e **pausado**.

## Estrutura do repositório

```
lakehouse-cota-parlamentar/
├── databricks.yml                    # bundle: nome, target dev (mode development), warehouse do painel
├── resources/
│   ├── cota_parlamentar.job.yml      # Job: 4 tasks, parâmetro ano, tags, schedule pausado
│   └── cota_parlamentar.dashboard.yml # painel AI/BI publicado pelo bundle
├── dashboards/
│   └── cota_parlamentar.lvdash.json  # definição do painel (datasets e widgets)
├── src/
│   ├── 01_extract.py                 # fonte → landing (JSON Lines por mês, versionado por hash) + conferência
│   ├── 02_bronze.py                  # Auto Loader → camara.bronze.cota_raw
│   ├── 03_silver.py                  # tipagem, data quality, MERGE → camara.silver.despesas
│   └── 04_gold.sql                   # KPIs + conferência Σ Gold = Σ Silver
└── docs/
    ├── arquitetura.md                # diagrama da arquitetura
    └── evidencias/
        ├── conferencias.md           # saídas reais das conferências
        ├── dashboard_visao_geral.png # print do painel
        └── job_run_verde.png         # print do run completo
```

## Camadas e objetos no Unity Catalog

Catálogo **`camara`**:

| Camada | Objeto | Tipo | Conteúdo | Linhas (2025) |
|---|---|---|---|---|
| Landing | `camara.bronze.landing` → `cota/ano={ano}/mes={MM}/cota_{ano}_{MM}[_{carimbo}_{hash8}].json` | Volume | arquivo da Câmara em JSON Lines, intacto, novo arquivo só quando o conteúdo muda | 209.097 (12 arquivos) |
| Landing | `camara.bronze.checkpoints` → `cota/ano={ano}` | Volume | checkpoint e schema do Auto Loader | n/a |
| 🥉 Bronze | `camara.bronze.cota_raw` | Delta | registros crus (tudo string) + `ingest_at`, `source_file`, `_rescued_data` | 209.097 |
| 🥈 Silver | `camara.silver.despesas` | Delta | 1 linha = 1 lançamento, 35 colunas tipadas e comentadas, flags de DQ | 209.097 |
| 🥈 Silver | `camara.silver.dq_resultados` | Delta | violações por regra, a cada execução | 4 por execução |
| 🥇 Gold | `camara.gold.gasto_partido_uf_mes` | Delta | gasto por partido, UF e mês | 2.626 |
| 🥇 Gold | `camara.gold.fornecedores_por_tipo` | Delta | fornecedores por tipo de despesa, com ranking | 22.547 |
| 🥇 Gold | `camara.gold.ranking_deputados` | Delta | ranking anual de deputados e lideranças | 574 |
| 🥇 Gold | `camara.gold.gasto_detalhado` | Delta | base do painel: mês × partido × UF × tipo × deputado × fornecedor | 123.870 |

Todas as tabelas Silver e Gold têm `COMMENT` na tabela e em **todas** as colunas.

## Decisões

**Fonte: arquivo anual em vez da API paginada.** Uma requisição de 8,8 MB em vez de mais de 2.000
páginas de 100 itens, deputado por deputado. Detalhes e testes em [A fonte](#a-fonte).

**Grão da Silver.** Uma linha corresponde a um lançamento de despesa: um documento (ou parcela
de documento) de um deputado, como a Câmara publica. Estornos são lançamentos próprios.

**Chave de 7 campos.** A fonte não tem chave única. Testes de unicidade na Bronze de 2025:

| Chave candidata | Grupos repetidos |
|---|---|
| `idDocumento` | 6.891 |
| `numeroDeputadoID, idDocumento, parcela` | 7.419 |
| `numeroDeputadoID, idDocumento, numero, parcela, mes` | 6.195 |
| idem + `lote` | 6.195 |
| idem + `lote, ressarcimento` | 6.195 |
| idem + `lote, numeroSubCota, cnpjCPF` | 6.162 |
| (A) `numeroDeputadoID, idDocumento, numero, parcela, mes, valorDocumento, lote` | 70 |
| (A) + `numeroSubCota` | 49 |
| (A) + `numeroSubCota, restituicao` | 0, mas usa coluna de versão |
| **`numeroDeputadoID, idDocumento, numero, parcela, mes, valorLiquido, lote`** | **0** |

Um mesmo documento pode ter vários lançamentos que só se distinguem pelo valor. Na maioria dos
casos, são bilhetes de passagem aérea com emissão e estorno:

| Bilhete | Lançamentos |
|---|---|
| `9572215631570` (BSB/AJU) | +560,47 e −560,47 |
| `9572243430410` (BSB/JPA) | +1.717,42 e −1.717,42 |
| `BFBWSI` (BSB/CGH) | +494,83 e −3,34 (estorno parcial) |

Trocar `valorLiquido` por `valorDocumento` resolve os estornos, mas sobram 70 documentos com duas
linhas cada. Neles, a correção não altera o lançamento original: ela vira um **lançamento novo**.

| Documento | Linha 1 | Linha 2 |
|---|---|---|
| Fatura Claro `7869356` (R$ 705,92) | 309,68 em MANUTENÇÃO DE ESCRITÓRIO | 396,24 em TELEFONIA (mesma fatura dividida em 2 subcotas) |
| Sem Parar `7871492` (R$ 176,37) | reembolso de 176,37 | líquido 0, restituição de 20,00 |
| Locadora JMX `7875368` (R$ 8.100) | reembolso de 8.100 | líquido 0, restituição integral de 8.100 |

A única combinação sem `valorLiquido` que fica única inclui `restituicao`, que é justamente uma
coluna de versão. Com ela na chave, uma restituição nunca seria detectada como mudança. Por isso
essa opção foi descartada.

**Conclusão:** a fonte funciona como um **livro-caixa**. Estornos, divisões de subcota e
restituições são publicados como lançamentos novos, e por isso `valor_liquido` faz parte da
identidade do lançamento. A chave adotada é
`numeroDeputadoID, idDocumento, numero, parcela, mes, valorLiquido, lote`, gravada como
`chave_despesa = sha2-256(...)`.

**Versão.** As colunas de versão cobrem as correções feitas no **próprio** lançamento:
`valor_glosa`, `valor_restituicao` e `data_pagamento_restituicao`, além das flags de DQ. O
`MERGE` só faz `UPDATE` quando alguma delas muda, com comparação null-safe `<=>`.

**Landing versionada por conteúdo.** O `01_extract` calcula o sha256 do conteúdo de cada mês. Se
já existe na pasta um arquivo com o mesmo hash, nada é gravado. Se o conteúdo mudou, grava um
**novo** arquivo `cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json`, sem sobrescrever o anterior.
Motivo: o Auto Loader (`cloudFiles.allowOverwrites = false`, o padrão) ignora arquivo sobrescrito,
então uma republicação da Câmara nunca chegaria à Bronze. Com um arquivo novo, ela chega: a
Silver deduplica pela chave, mantendo o maior `ingest_at`, e o `MERGE` atualiza só o que mudou.
A conferência Fonte = Landing usa o arquivo **vigente** de cada mês, aquele cujo hash bate com a fonte.

**Bronze em tabela única.** O recorte é o `ano`. Dele derivam a pasta da landing
(`cota/ano={ano}`), o checkpoint do Auto Loader (`checkpoints/cota/ano={ano}`) e o filtro aplicado
na Silver e na Gold. Todos os anos vão para `camara.bronze.cota_raw`: uma tabela por ano
fragmentaria a Bronze sem ganho, e a rastreabilidade fica na coluna `source_file`.

**Escopo.** Entram todos os tipos de despesa, sem filtro. As 7.841 linhas de TELEFONIA com
`idDocumento = 0` também entram, porque são lançamentos legítimos (ramais).

**Estornos.** Os 8.039 lançamentos com valor negativo ficam marcados como `is_estorno` e, na Gold,
abatem o gasto do grupo em que caem.

**`""` → `null`.** A Bronze guarda campos vazios como string vazia. Na Silver, todo texto passa por
`nullif(trim(x), '')` antes do `try_cast`/`try_to_timestamp`. O CNPJ/CPF fica só com os dígitos.

**Auto Loader com `availableNow`.** A Bronze lê a landing em modo streaming incremental e para
quando não há mais arquivos novos. O checkpoint garante que reexecutar não duplica: em todas as execuções
seguintes à primeira (13 até agora), a Bronze gravou 0 linhas.

**Data quality, avaliada antes do MERGE:**

| Regra | Verificação | Ação | Violações (2025) |
|---|---|---|---|
| R1 | `chave_despesa` não nula e única no lote | **falha o Job** | 0 |
| R2 | `data_emissao` não futura, ano em `[ano-1, ano]`; nula só em TELEFONIA e AUXÍLIO-MORADIA | marca `dq_data_suspeita` | 860 |
| R3 | `valor_liquido` entre −50.000 e 200.000 | marca `dq_valor_atipico` | 1 |
| R4 | CNPJ/CPF com 11 ou 14 dígitos, quando preenchido | marca `dq_documento_invalido` | 0 |

- **R2:** as 860 violações são emissões datadas de 2026, em competências de 2025. O auxílio-moradia
  entrou como exceção porque não tem documento com data de emissão. Antes da exceção, a R2 marcava 1.694 linhas.
- **R3:** a faixa foi escolhida olhando a distribuição: mediana R$ 252,87, p99,9% R$ 33.300,
  máximo R$ 140.000. Os valores altos vêm de *Divulgação da atividade parlamentar*.
- As flags **marcam, não excluem**. As contagens de cada execução ficam em `camara.silver.dq_resultados`.

**Gold.** Inclui todas as linhas da Silver, com estornos e linhas marcadas. Lançamentos sem
partido são das lideranças (937 linhas, UF `NA`) e aparecem como `SEM PARTIDO`.
`fornecedores_por_tipo` não corta top N, para que a soma bata com a Silver. Quem consome filtra
`ranking_no_tipo <= 10`.

## Conferências

| Conferência | Esperado | Obtido | |
|---|---|---|---|
| Landing × Fonte | 209.097 | 209.097 | ✔ |
| Landing × API REST paginada (10 deputados) | todo documento da Landing na API | 4.084 de 4.084 | ✔ |
| Bronze × Landing | 209.097 | 209.097 | ✔ |
| Landing na reexecução (mesmo conteúdo) | 0 arquivos novos | 0 arquivos novos | ✔ |
| Bronze na 2ª execução (checkpoint) | +0 linhas | +0 linhas | ✔ |
| Silver × Bronze deduplicada (0 descartes) | 209.097 | 209.097 | ✔ |
| MERGE na 1ª execução | 209.097 inseridas | 209.097 inseridas, 0 atualizadas | ✔ |
| MERGE na 2ª execução | 0 linhas | 0 inseridas, 0 atualizadas | ✔ |
| Σ `gasto_partido_uf_mes` × Silver | R$ 240.353.645,33 · 209.097 | R$ 240.353.645,33 · 209.097 | ✔ |
| Σ `fornecedores_por_tipo` × Silver | R$ 240.353.645,33 · 209.097 | R$ 240.353.645,33 · 209.097 | ✔ |
| Σ `ranking_deputados` × Silver | R$ 240.353.645,33 · 209.097 | R$ 240.353.645,33 · 209.097 | ✔ |
| Σ `gasto_detalhado` × Silver | R$ 240.353.645,33 · 209.097 | R$ 240.353.645,33 · 209.097 | ✔ |

As conferências são `assert` no código: se alguma falhar, a task falha e o Job fica vermelho.
As saídas completas estão em [`docs/evidencias/conferencias.md`](docs/evidencias/conferencias.md).

## Execuções no Databricks

Execuções do Job `Raio-X da Cota Parlamentar · Lakehouse` em 11/12/2026, com os números do
histórico Delta (`DESCRIBE HISTORY`) e dos outputs das tasks:

| Evidência | Carga original<br>`444896971859200` → `436527533939390` → `806598015595782` | Run verde<br>`806330766534840` | Replay<br>`819240013381159` | Replay<br>`79198660256782` |
|---|---:|---:|---:|---:|
| Tasks com sucesso | 1/1 → 2/2 → 3/3 | 4/4 | 4/4 | 4/4 |
| Arquivos novos na landing | 12 | 0¹ | 0 | 0 |
| Linhas novas na Bronze | 209.097 | 0 | 0 | 0 |
| Silver: linhas inseridas | 209.097 | 0 | 0 | 0 |
| Silver: linhas atualizadas | 0 | 0 | 0 | 0 |
| Conferência Gold = Silver | n/a² | ✔ | ✔ | ✔ |

¹ Antes da landing versionada, o extract regravava os 12 arquivos no mesmo caminho; o Auto Loader
ignorou a regravação e a Bronze recebeu 0 linhas. Com a versão por hash, os replays gravam 0 arquivos.
² A Gold ainda não existia na carga original. A soma bate com R$ 240.353.645,33 e 209.097
lançamentos em todas as execuções com a task `gold`.

Entre a carga original e o run verde, as execuções de desenvolvimento registraram dois `UPDATE`s
esperados no MERGE: 209.097 linhas quando as flags de DQ foram preenchidas, e 834 linhas quando o
auxílio-moradia virou exceção da R2. Nas demais execuções, o MERGE mexeu em 0 linhas. Os dois runs
vermelhos (`954582213991494` e `473276768617337`) foram falhas da task `gold` durante o
desenvolvimento: comentários de coluna não são aceitos no `CREATE TABLE AS SELECT`. A correção veio
logo em seguida. O histórico completo está em
[`docs/evidencias/conferencias.md`](docs/evidencias/conferencias.md).

## Como rodar

**Pré-requisitos:** uma conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition)
e a [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) (v0.2xx ou mais nova).

```bash
# 1. autenticar (abre o navegador; o token fica no ~/.databrickscfg, fora do repositório)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile dev

# 2. clonar
git clone https://github.com/Wendislau/lakehouse-cota-parlamentar.git
cd lakehouse-cota-parlamentar
```

Em `databricks.yml`, ajuste `workspace.host` para o seu workspace. Depois:

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run      -t dev cota_parlamentar
```

Para outro ano, rode com o parâmetro `ano`. Cada notebook também tem o widget `ano` para rodar
isoladamente.

```bash
databricks bundle run -t dev cota_parlamentar --params ano=2024
```

O primeiro notebook cria o catálogo `camara`, os schemas `bronze`, `silver` e `gold` e os volumes.

## Evidências

- [`docs/evidencias/conferencias.md`](docs/evidencias/conferencias.md): saídas reais das contagens,
  métricas dos MERGEs, histórico das tabelas, `dq_resultados` e totais Gold × Silver.
- [`dashboards/cota_parlamentar.lvdash.json`](dashboards/cota_parlamentar.lvdash.json): definição do
  painel AI/BI, publicada pelo bundle (`resources/cota_parlamentar.dashboard.yml`).
- Painel publicado: partidos e gasto médio por UF, e a página de fornecedores e deputados com filtros aplicados:

![Painel: partidos e gasto médio por deputado por UF](docs/evidencias/dashboard_partidos_uf.png)

![Painel: fornecedores e deputados, filtrado por Combustíveis e PE](docs/evidencias/dashboard_fornecedores_deputados.png)

- Run completo do Job, com as 4 tasks verdes:

![Run do Job verde](docs/evidencias/job_run_verde.png)

## Próximos passos

- **Catálogo como variável do bundle** e parâmetro do Job, em vez do `camara` fixo nos notebooks,
  para rodar em outro workspace sem editar código.
- **Testes unitários e CI**: extrair a lógica pura (hash da landing, montagem da chave, regras de DQ)
  para um módulo Python e rodar `ruff` e `pytest` no GitHub Actions a cada push.
- **Specs com critérios de aceite** por camada, ligando cada critério a um teste ou a uma execução.
- **Reprodução sem Databricks**: exportar as Golds para CSV e versionar um script que refaça os KPIs localmente.
- **Mais anos**: rodar o Job com `ano=2023` e `ano=2024` para comparar a evolução entre legislaturas.
