# Evidências: conferências do pipeline (ano 2025)

Saídas reais das execuções do Job `Raio-X da Cota Parlamentar · Lakehouse` e de consultas no
SQL Warehouse, em 11/12/2026.

- **Parte A: fonte atual, API REST paginada**, catálogo `camara_api`. Runs **68500113230954**
  (1ª carga, 7 min 17 s) e **467518396127990** (replay, 6 min 28 s), as 4 tasks em SUCCESS.
- **Parte B: versão anterior, arquivo anual** `Ano-{ano}.json.zip`, catálogo `camara` (mantido
  intacto). Run de referência 806330766534840.

# Parte A: API REST paginada (catálogo `camara_api`)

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

# Parte B: versão anterior, arquivo anual (catálogo `camara`)
## 1. Fonte → Landing (`01_extract`)

```
Ano: 2025
Fonte: https://www.camara.leg.br/cotas/Ano-2025.json.zip
Destino: /Volumes/camara/bronze/landing/cota/ano=2025
Zip: 8.8 MB · registros na fonte: 209,097
mes=01:  13,999 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=01/cota_2025_01.json
mes=02:  20,494 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=02/cota_2025_02.json
mes=03:  20,303 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=03/cota_2025_03.json
mes=04:  21,760 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=04/cota_2025_04.json
mes=05:  21,549 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=05/cota_2025_05.json
mes=06:  19,666 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=06/cota_2025_06.json
mes=07:  20,421 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=07/cota_2025_07.json
mes=08:  15,778 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=08/cota_2025_08.json
mes=09:  15,338 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=09/cota_2025_09.json
mes=10:  15,388 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=10/cota_2025_10.json
mes=11:  13,605 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=11/cota_2025_11.json
mes=12:  10,796 registros → /Volumes/camara/bronze/landing/cota/ano=2025/mes=12/cota_2025_12.json
Fonte:   209,097
Landing: 209,097
OK: Fonte = Landing
```

### Landing versionada por conteúdo: reexecução com o mesmo conteúdo

Runs 819240013381159 e 79198660256782, as duas primeiras após a mudança. O hash de cada mês bate
com o arquivo já existente, então nada é gravado:

```
mes=01:  13,999 registros · sem mudança     → cota_2025_01.json
mes=02:  20,494 registros · sem mudança     → cota_2025_02.json
...
mes=12:  10,796 registros · sem mudança     → cota_2025_12.json
Arquivos novos nesta execução: 0
Fonte:   209,097
Landing: 209,097 (arquivos vigentes de 12 meses)
OK: Fonte = Landing
```

Nas duas execuções: 0 arquivos novos, Bronze com 209.097 linhas e MERGE com 0 linhas afetadas.

### Landing × API REST paginada (`camara.bronze.conferencia_api`, run 457029192198590)

`/deputados`: 513 deputados em 6 páginas. Amostra: os 10 primeiros por id presentes no arquivo.
Despesas por deputado com `itens=100`, seguindo `next`: 53 páginas no total, 42,5 s.

```
id_api | nome              | uf | pags | x_total | api | landing | casados | so_api_guid | so_api_outros | so_landing | soma_doc_api | soma_doc_landing | liq_invertido | ok
62881  | Danilo Forte      | CE | 6    | 506     | 506 | 445     | 445     | 61          | 0             | 0          | 484529.91    | 484529.91        | 386           | true
66385  | Julio Arcoverde   | PI | 4    | 318     | 318 | 195     | 195     | 123         | 0             | 0          | 424598.55    | 424598.55        | 69            | true
66828  | Fausto Pinato     | SP | 4    | 381     | 381 | 365     | 365     | 16          | 0             | 0          | 502962.96    | 502962.96        | 332           | true
69871  | Bacelar           | BA | 3    | 253     | 253 | 223     | 223     | 30          | 0             | 0          | 539160.39    | 539160.79        | 161           | true
72442  | Felipe Carreras   | PE | 7    | 661     | 661 | 554     | 554     | 107         | 0             | 0          | 473663.64    | 473663.64        | 403           | true
73433  | Arlindo Chinaglia | SP | 5    | 434     | 434 | 405     | 405     | 29          | 0             | 0          | 459654.99    | 459654.99        | 372           | true
73441  | Celso Russomanno  | SP | 9    | 832     | 832 | 653     | 653     | 179         | 0             | 0          | 264564.75    | 264564.75        | 470           | true
73486  | Pompeo de Mattos  | RS | 9    | 839     | 839 | 813     | 813     | 26          | 0             | 0          | 597951.49    | 597951.49        | 772           | true
73579  | Alberto Fraga     | DF | 1    | 83      | 83  | 71      | 71      | 12          | 0             | 0          | 434984.09    | 434984.09        | 52            | true
73604  | Rui Falcão        | SP | 5    | 418     | 418 | 360     | 360     | 58          | 0             | 0          | 445386.02    | 445386.02        | 300           | true
```

- Todos os 4.084 documentos da Landing existem na API, com o mesmo `valorDocumento`. A diferença de
  R$ 0,40 no Bacelar vem do arredondamento do arquivo (ex.: 11186.75 na API, 11186.8 no arquivo, em 8 documentos).
- 641 documentos só na API têm id em formato GUID (ex.: `7BB3D7CE-…`, lote 0). Nos casos inspecionados
  (Alberto Fraga, 12 de 12) são passagens do SIGEPA que o arquivo anual não traz.
- Em 3.317 dos 4.084 casados, a API devolve o `valorLiquido` com sinal trocado em relação ao arquivo
  (documento de R$ 190, líquido -190). Por isso a comparação usa `valorDocumento`.

## 2. Landing → Bronze (`02_bronze`)

```
Landing: 209,097
Bronze:  209,097
OK: Landing = Bronze
```

**Reexecução sem duplicar.** `DESCRIBE HISTORY camara.bronze.cota_raw`: só a primeira execução
gravou dados (2 micro-lotes: 169.308 + 39.789 = 209.097). As execuções seguintes só reaplicaram o
`COMMENT` da tabela (`SET TBLPROPERTIES`), sem gravar nenhuma linha:

| version | operation | linhas gravadas |
|---|---|---|
| 0 | CREATE TABLE | n/a |
| 1 | STREAMING UPDATE | 169.308 |
| 2 | STREAMING UPDATE | 39.789 |
| 3 | SET TBLPROPERTIES (COMMENT da 1ª execução) | 0 |
| 4 a 14 | SET TBLPROPERTIES (11 execuções seguintes do Job) | 0 |

```
bronze  | arquivos | primeira_ingestao        | ultima_ingestao
209097  | 12       | 2026-12-11T16:36:38.724Z | 2026-12-11T16:36:39.622Z
```

## 3. Testes de unicidade de chave (Bronze)

| Chave candidata | Grupos repetidos | Linhas envolvidas |
|---|---|---|
| `idDocumento` | 6.891 | 21.980 |
| `numeroDeputadoID, idDocumento, parcela` | 7.419 | 21.958 |
| `numeroDeputadoID, idDocumento, numero, parcela, mes` | 6.195 | 12.534 |
| idem + `lote` | 6.195 | 12.534 |
| idem + `lote, ressarcimento` | 6.195 | 12.534 |
| idem + `lote, numeroSubCota, cnpjCPF` | 6.162 | 12.468 |
| (A) `numeroDeputadoID, idDocumento, numero, parcela, mes, valorDocumento, lote` | 70 | 140 |
| (A) + `ressarcimento` | 70 | 140 |
| (A) sem `lote` | 70 | 140 |
| (A) + `numeroSubCota` | 49 | 98 |
| (A) + `numeroSubCota, restituicao` (usa coluna de versão: descartada) | 0 | 0 |
| **idem 5 campos + `valorLiquido, lote`** (adotada) | **0** | **0** |

Nos 70 grupos de (A), os pares sempre diferem em `valorLiquido`: 49 são lançamento + restituição
e 21 são o mesmo documento dividido entre duas subcotas. Nenhum par é idêntico nas colunas de valor.

```
idDocumento | valorDocumento | valorGlosa | valorLiquido | restituicao | descricao
7869356     | 705.92         | 0          | 309.68       |             | MANUTENÇÃO DE ESCRITÓRIO DE APOIO À ATIVIDADE
7869356     | 705.92         | 0          | 396.24       |             | TELEFONIA
7871492     | 176.37         | 0          | 176.37       |             | SERVIÇO DE TÁXI, PEDÁGIO E ESTACIONAMENTO
7871492     | 176.37         | 0          | 0            | 20.0        | SERVIÇO DE TÁXI, PEDÁGIO E ESTACIONAMENTO
7875368     | 8100           | 0          | 8100         |             | LOCAÇÃO OU FRETAMENTO DE VEÍCULOS AUTOMOTORES
7875368     | 8100           | 0          | 0            | 8100.0      | LOCAÇÃO OU FRETAMENTO DE VEÍCULOS AUTOMOTORES
```

Consistência dos valores (209.097 linhas): `valorGlosa` ≠ 0 em 9.879 linhas, vazio em 835;
`valorLiquido` ≠ `valorDocumento − valorGlosa` em 1.109 linhas (auxílio-moradia e restituições);
`restituicao` preenchida em 886 linhas.

Linhas com `idDocumento = 0`: 7.841 (todas TELEFONIA). Linhas com `idDocumento` nulo: 1.

Exemplos de grupos repetidos na chave de 5 campos, todos de `PASSAGEM AÉREA - SIGEPA`:

```
idDocumento | numero        | mes | dataEmissao         | valorLiquido | trecho
302507      | 9572215631570 | 01  | 2025-01-15T12:00:00 |   -560.47    | BSB/AJU
302507      | 9572215631570 | 01  | 2025-01-15T12:00:00 |    560.47    | BSB/AJU
351095      | 9572243430410 | 07  | 2025-07-29T12:00:00 |  -1717.42    | BSB/JPA
351095      | 9572243430410 | 07  | 2025-07-29T12:00:00 |   1717.42    | BSB/JPA
302323      | BFBWSI        | 01  | 2025-01-14T12:00:00 |     -3.34    | BSB/CGH
302323      | BFBWSI        | 01  | 2025-01-14T12:00:00 |    494.83    | BSB/CGH
```

## 4. Bronze → Silver (`03_silver`)

```
Linhas na bronze (2025):        209,097
Linhas após deduplicar:          209,097
Descartadas (chave repetida no lote, mantido o maior ingest_at): 0
Bronze (2025):            209,097
Silver (2025):            209,097
OK: Silver = Bronze deduplicada
```

### Métricas dos MERGEs (`DESCRIBE HISTORY camara.silver.despesas`)

| version | operation | origem | inseridas | atualizadas | o que aconteceu |
|---|---|---|---|---|---|
| 0 | CREATE TABLE | n/a | n/a | n/a | criação do contrato |
| 1 | MERGE | 209.097 | **209.097** | 0 | 1ª carga |
| 2 | MERGE | 209.097 | 0 | **0** | 2ª execução: idempotente |
| 3 | MERGE | 209.097 | 0 | 209.097 | entrada das regras de DQ (flags null → preenchidas) |
| 4 | MERGE | 209.097 | 0 | **0** | reexecução: idempotente |
| 6 | MERGE | 209.097 | 0 | **834** | exceção do auxílio-moradia na R2: só as linhas cuja flag mudou |
| 8, 10, 12, 14, 16 | MERGE | 209.097 | 0 | **0** | execuções seguintes: idempotente |

As versões 5, 7, 9, 11, 13 e 15 são `CHANGE COLUMN`, a reaplicação do comentário da coluna `dq_data_suspeita`.

### Data quality (`camara.silver.dq_resultados`, última execução)

```
executado_em             | regra                                                            | violacoes | acao
2026-12-11T17:04:52.468Z | R1 chave_despesa nula ou repetida no lote                        | 0         | falha o Job
2026-12-11T17:04:52.468Z | R2 data_emissao futura, fora de [ano-1, ano] ou nula fora de ... | 860       | marca dq_data_suspeita
2026-12-11T17:04:52.468Z | R3 valor_liquido fora de [-50000, 200000]                        | 1         | marca dq_valor_atipico
2026-12-11T17:04:52.468Z | R4 cnpj_cpf_fornecedor sem 11 ou 14 dígitos                      | 0         | marca dq_documento_invalido
```

Evolução da R2 entre as execuções gravadas:

| execução (UTC) | R2 | R3 |
|---|---|---|
| 16:46:42 | 1.694 | 1 |
| 16:48:19 | 1.694 | 1 |
| 16:51:56 (auxílio-moradia vira exceção) | 860 | 1 |
| 16:53:26 a 17:04:52 (5 execuções) | 860 | 1 |

Perfil da Silver:

```
silver | estornos | total        | r2  | r3 | r4 | id_documento = 0
209097 | 8039     | 240353645.33 | 860 | 1  | 0  | 7841
```

Distribuição de `valor_liquido`, base da faixa da R3:

```
min       | p0,1%   | p1%        | p50    | p99     | p99,9%  | max
-61932.80 | -3447.0 | -1766.3976 | 252.87 | 14555.0 | 33300.0 | 140000.00
```

## 5. Silver → Gold (`04_gold`)

```
silver_valor | silver_qtd | g1_valor     | g1_qtd | g2_valor     | g2_qtd | g3_valor     | g3_qtd
240353645.33 | 209097     | 240353645.33 | 209097 | 240353645.33 | 209097 | 240353645.33 | 209097
```

- g1 = `gasto_partido_uf_mes` (2.626 linhas)
- g2 = `fornecedores_por_tipo` (22.547 linhas)
- g3 = `ranking_deputados` (574 linhas)

`assert_true` sobre os três pares (valor e quantidade): OK. Linhas sem partido: 937 (lideranças).
Linhas sem UF: 0.

### Gold do painel: `gasto_detalhado`

Acrescentada para os filtros do painel AI/BI (mês × partido × UF × tipo × deputado × fornecedor).
O notebook ganhou o 4º par na conferência (`ok_detalhado`). Run `87258994496435`: 4/4 tasks verdes.

```
linhas | valor_liquido_total | qtd_lancamentos
123870 | 240353645.33        | 209097
```

Soma igual à Silver (R$ 240.353.645,33 · 209.097 lançamentos). Consultas do painel conferidas por SQL:
sem filtro, total R$ 240.353.645,33, 562 deputados e 22.253 fornecedores distintos. Com UF = RR:
R$ 4.482.657,54, 1.952 lançamentos, 8 deputados e média de R$ 560.332,19 por deputado.

### Top 5 de cada Gold

`gasto_partido_uf_mes`:

```
mes | sigla_partido | sigla_uf | qtd_lancamentos | qtd_deputados | valor_liquido_total | ticket_medio
7   | PL            | SP       | 599             | 18            | 679064.01           | 1133.66
2   | PL            | SP       | 743             | 17            | 642822.78           | 865.17
6   | PL            | MG       | 666             | 14            | 631294.22           | 947.89
7   | PL            | MG       | 719             | 14            | 627316.36           | 872.48
5   | PL            | SP       | 707             | 17            | 620562.16           | 877.74
```

`fornecedores_por_tipo`:

```
tipo_despesa                                  | fornecedor                               | qtd  | valor_liquido_total | ranking_no_tipo
PASSAGEM AÉREA - SIGEPA                       | TAM                                      | 25347| 16365348.28         | 1
PASSAGEM AÉREA - SIGEPA                       | GOL                                      | 6111 | 6052293.88          | 2
PASSAGEM AÉREA - SIGEPA                       | AZUL                                     | 5661 | 4696245.04          | 3
DIVULGAÇÃO DA ATIVIDADE PARLAMENTAR.          | Facebook Serviços Online do Brasil Ltda. | 888  | 3251951.87          | 1
LOCAÇÃO OU FRETAMENTO DE VEÍCULOS AUTOMOTORES | PANTANAL VEÍCULOS LTDA.                  | 730  | 3227314.77          | 1
```

`ranking_deputados`:

```
ranking | nome_parlamentar      | sigla_partido | sigla_uf | valor_liquido_total | qtd_lancamentos
1       | Gabriel Mota          | UNIÃO         | RR       | 621578.60           | 63
2       | Eduardo Velloso       | SOLIDARIEDADE | AC       | 608822.06           | 424
3       | Albuquerque           | REPUBLICANOS  | RR       | 607323.43           | 219
4       | Cristiane Lopes       | PODE          | RO       | 602717.30           | 755
5       | Defensor Stélio Dener | UNIÃO         | RR       | 597495.50           | 185
```

## 6. Run do Job

![Run do Job verde](job_run_verde.png)

*Run 806330766534840 no Databricks: `extract` (34 s) → `bronze` (13 s) → `silver` (27 s) → `gold` (38 s), todas Succeeded, em serverless. Total: 1 min 54 s.*
