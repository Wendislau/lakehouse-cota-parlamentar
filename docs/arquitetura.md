# Arquitetura

Pipeline medalhão no Databricks, orquestrado por um Job definido num Asset Bundle
(`resources/cota_parlamentar.job.yml`). As tasks são `extract → bronze → silver → gold`, e o
parâmetro `ano` é repassado a todas.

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

| Task | Notebook | Entrada | Saída |
|---|---|---|---|
| `extract` | `src/01_extract.py` | `https://www.camara.leg.br/cotas/Ano-{ano}.json.zip` | volume `camara.bronze.landing`, JSON Lines por mês |
| `bronze` | `src/02_bronze.py` | landing do ano | `camara.bronze.cota_raw` (Auto Loader, `availableNow`) |
| `silver` | `src/03_silver.py` | bronze do ano | `camara.silver.despesas` (DQ + MERGE) e `camara.silver.dq_resultados` |
| `gold` | `src/04_gold.sql` | silver do ano | `camara.gold.gasto_partido_uf_mes`, `fornecedores_por_tipo`, `ranking_deputados`, `gasto_detalhado` (base do painel) |

As decisões de modelagem (grão, chave, versão, escopo e regras de qualidade) estão no
[README](../README.md#decisões).
