# Evidências: conferências do pipeline (ano 2025)

Saídas reais das execuções do Job `Raio-X da Cota Parlamentar · Lakehouse` (catálogo `camara_api`)
e de consultas no SQL Warehouse. Todos os runs abaixo terminaram com as 4 tasks em SUCCESS.

| Run | Data | `modo` | Requisições | `extract` | Job | Arquivos novos | MERGE |
|---|---|---|---:|---:|---:|---:|---|
| 68500113230954 (1ª carga) | 11/12/2026 | (antes do parâmetro) | 3.389 | 5 min 8 s | 7 min 17 s | 12 | 235.681 inseridas |
| 467518396127990 (replay) | 11/12/2026 | (antes do parâmetro) | 3.389 | 4 min 49 s | 6 min 28 s | 0 | 0 |
| 607124969920297 | 14/12/2026 | `completo` | 3.302 | 296 s | 7 min 56 s | 0 | 0 |
| 70135749070786 | 14/12/2026 | `incremental` | 745 | 72 s | 3 min 44 s | 0 | 0 |

![Replay de 11/12/2026 (run 467518396127990), as 4 tasks verdes](job_run_verde.png)

A versão anterior do projeto, com o arquivo anual `Ano-{ano}.json.zip` (catálogo `camara`, runs
806330766534840, 819240013381159 e 79198660256782), tem as conferências no histórico do Git.

## A0. `incremental` × `completo` (`01_extract`, 14/12/2026)

`completo` (run 607124969920297): status consultado só de quem tem despesa (562 dos 649 deputados).

```
Ano: 2025 · legislatura(s): [57] · modo: completo · meses consultados: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
/deputados: 879 registros em 9 páginas → 649 deputados distintos
Despesas: 235,725 itens em 2,731 páginas · 562 deputados com despesa · 215s
OK: X-Total-Count = itens recebidos em cada um dos 649 deputados · Σ 235,725
Status: 562 consultados na API · 0 reaproveitados do cache
mes=01..12: sem mudança (mesmos 12 arquivos de 11/12/2026)
Arquivos novos nesta execução: 0
OK: API = Landing
Modo completo · meses [1, ..., 12] · 3,302 requisições à API · 296s no extract
```

`incremental` (run 70135749070786), padrão do Job:

```
Ano: 2025 · legislatura(s): [57] · modo: incremental · meses consultados: [11, 12]
/deputados: 879 registros em 9 páginas → 649 deputados distintos
Despesas: 33,194 itens em 736 páginas · 527 deputados com despesa · 57s
OK: X-Total-Count = itens recebidos em cada um dos 649 deputados · Σ 33,194
Status: 0 consultados na API · 527 reaproveitados do cache
mes=11:  18,183 registros · sem mudança     → cota_2025_11_20261211200141_8fc6fd49.json
mes=12:  15,011 registros · sem mudança     → cota_2025_12_20261211200141_74e6ec11.json
Arquivos novos nesta execução: 0
API (Σ X-Total-Count): 33,194
Landing:               33,194 (arquivos vigentes de 2 meses)
OK: API = Landing
Modo incremental · meses [11, 12] · 745 requisições à API · 72s no extract
```

Nos dois: Bronze 235.725 (+0), Silver 235.681, `MERGE` com 0 inseridas e 0 atualizadas, e
Σ `gold.gasto_partido_uf_mes` = Σ Silver = R$ 264.174.220,35 em 235.681 lançamentos.

## A1. API → Landing (`01_extract`, run 68500113230954)

```
Ano: 2025 · legislatura(s): [57]
Catálogo: camara_api
Destino: /Volumes/camara_api/bronze/landing/cota/ano=2025
/deputados: 879 registros em 9 páginas → 649 deputados distintos
Status de 649 deputados em 54s
Despesas: 235,725 itens em 2,731 páginas · 562 deputados com despesa · 206s
Requisições: 3,389 · novas tentativas: 0
OK: Σ X-Total-Count = itens recebidos = 235,725
mes=01:  13,948 registros · gravado novo    → cota_2025_01_20261211200141_83213134.json
mes=02:  20,398 registros · gravado novo    → cota_2025_02_20261211200141_901153fe.json
mes=03:  20,227 registros · gravado novo    → cota_2025_03_20261211200141_1db47849.json
mes=04:  21,664 registros · gravado novo    → cota_2025_04_20261211200141_165d15ff.json
mes=05:  21,474 registros · gravado novo    → cota_2025_05_20261211200141_37345f6b.json
mes=06:  19,608 registros · gravado novo    → cota_2025_06_20261211200141_b440f8a9.json
mes=07:  20,377 registros · gravado novo    → cota_2025_07_20261211200141_4ab11999.json
mes=08:  21,554 registros · gravado novo    → cota_2025_08_20261211200141_56cc6c22.json
mes=09:  21,346 registros · gravado novo    → cota_2025_09_20261211200141_b6c737b2.json
mes=10:  21,935 registros · gravado novo    → cota_2025_10_20261211200141_61cf7ce1.json
mes=11:  18,183 registros · gravado novo    → cota_2025_11_20261211200141_8fc6fd49.json
mes=12:  15,011 registros · gravado novo    → cota_2025_12_20261211200141_74e6ec11.json
Arquivos novos nesta execução: 12
API (Σ X-Total-Count): 235,725
Landing:               235,725 (arquivos vigentes de 12 meses)
OK: API = Landing
```

O `extract` também confere, deputado a deputado, que os itens recebidos somam o `X-Total-Count`
da primeira página (649 de 649 sem divergência). No replay (run 467518396127990), a API devolveu
o mesmo conteúdo e nenhum arquivo foi gravado:

```
Despesas: 235,725 itens em 2,731 páginas · 562 deputados com despesa · 207s
Requisições: 3,389 · novas tentativas: 0
mes=01:  13,948 registros · sem mudança     → cota_2025_01_20261211200141_83213134.json
...
mes=12:  15,011 registros · sem mudança     → cota_2025_12_20261211200141_74e6ec11.json
Arquivos novos nesta execução: 0
```

## A2. Landing → Bronze (`02_bronze`)

```
Origem: /Volumes/camara_api/bronze/landing/cota/ano=2025
Checkpoint: /Volumes/camara_api/bronze/checkpoints/cota/ano=2025
Tabela: camara_api.bronze.cota_raw
Landing: 235,725
Bronze:  235,725
OK: Landing = Bronze
```

`DESCRIBE HISTORY camara_api.bronze.cota_raw`: a 1ª carga gravou 202.531 + 33.194 = 235.725 linhas
(dois micro-lotes do Auto Loader); o replay não gerou nenhum `STREAMING UPDATE`.

## A3. Testes de unicidade de chave e sinal do `valorLiquido`

Feitos nos 235.725 itens de 2025 baixados da API (mesma paginação do `extract`):

| Chave candidata | Grupos repetidos | Linhas nesses grupos |
|---|---:|---:|
| `idDeputado, codDocumento` | 13.818 | 35.059 |
| + `parcela` | 13.816 | |
| + `numDocumento, mes, codLote` | 12.269 | |
| + `valorDocumento` | 114 | 229 |
| + `valorLiquido` | 43 | 87 |
| + `dataDocumento, tipoDespesa, cnpjCpfFornecedor` (11 campos) | 43 | 87 |

Os 43 grupos finais são cópias idênticas (todos os campos iguais), todas de `PASSAGEM AÉREA - SIGEPA`:
44 itens a mais, que a Silver descarta na deduplicação.

| Relação entre `valorLiquido` e `valorDocumento - valorGlosa` | Itens |
|---|---:|
| sinal oposto (reembolsos) | 169.431 |
| igual (SIGEPA, RPA, missão oficial, auxílio-moradia) | 66.074 |
| nenhuma das duas (reembolso parcial) | 220 |

## A4. Bronze → Silver (`03_silver`)

```
Linhas na bronze (2025):        235,725
Linhas após deduplicar:          235,681
Descartadas (chave repetida no lote, mantido o maior ingest_at): 44
R1 chave_despesa nula ou repetida no lote                                          0  falha o Job
R2 data_emissao futura, fora de [ano-1, ano] ou nula fora de TELEFONIA/AUXÍLIO-MORADIA      855  marca dq_data_suspeita
R3 valor_liquido fora de [-50000, 200000]                                          0  marca dq_valor_atipico
R4 cnpj_cpf_fornecedor sem 11 ou 14 dígitos                                        0  marca dq_documento_invalido
R1 OK: chave_despesa não nula e única no lote
Métricas do MERGE: {'num_affected_rows': 235681, 'num_updated_rows': 0, 'num_deleted_rows': 0, 'num_inserted_rows': 235681}
Bronze (2025):            235,725
Descartadas na dedup:      44
Bronze após dedup:         235,681
Silver (2025):            235,681
OK: Silver = Bronze deduplicada
```

`DESCRIBE HISTORY camara_api.silver.despesas`:

| Versão | Operação | Inseridas | Atualizadas |
|---:|---|---:|---:|
| 0 | CREATE TABLE | | |
| 1 | MERGE (run 68500113230954) | 235.681 | 0 |
| 2 | MERGE (run 467518396127990) | 0 | 0 |

Perfil da Silver: 13.630 estornos (`valor_liquido < 0`); 7.841 lançamentos de TELEFONIA com
`id_documento = 0`; 27.520 com `id_documento` em formato GUID (passagens SIGEPA); `valor_liquido`
entre −5.942,66 e 140.000,00, mediana 266,54. As 855 linhas da R2 são todas documentos datados de 2026.

## A5. Silver → Gold (`04_gold`)

| Tabela | Linhas | Σ `valor_liquido_total` | Σ `qtd_lancamentos` |
|---|---:|---:|---:|
| `silver.despesas` (2025) | 235.681 | 264.174.220,35 | 235.681 |
| `gold.gasto_partido_uf_mes` | 2.617 | 264.174.220,35 | 235.681 |
| `gold.fornecedores_por_tipo` | 22.516 | 264.174.220,35 | 235.681 |
| `gold.ranking_deputados` | 562 | 264.174.220,35 | 235.681 |
| `gold.gasto_detalhado` | 127.651 | 264.174.220,35 | 235.681 |

Os `assert` do notebook conferem cada soma e cada contagem contra a Silver, nas duas execuções.
Nenhum deputado ficou sem partido ou sem UF.

Top 5 por gasto: Helena Lima (PSD-RR) R$ 646.009,82 · Gabriel Mota (UNIÃO-RR) R$ 643.437,50 ·
Eduardo Velloso (SOLIDARIEDADE-AC) R$ 634.256,72 · Nicoletti (PL-RR) R$ 632.644,49 ·
Zezinho Barbary (PP-AC) R$ 629.429,47.

## A6. Painel

O painel AI/BI usa as tabelas sem catálogo (`gold.*`) e recebe `dataset_catalog = camara_api` do
bundle. Consultas conferidas no SQL Warehouse: total R$ 264.174.220,35, 235.681 lançamentos,
562 deputados, média R$ 470.060,89 por deputado, 22.222 fornecedores. Com o filtro UF = RR:
R$ 4.970.754,74, 2.219 lançamentos, 8 deputados, média R$ 621.344,34, 181 fornecedores.

