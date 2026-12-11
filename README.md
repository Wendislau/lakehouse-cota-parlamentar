# lakehouse-cota-parlamentar
Raio-X da Cota Parlamentar: Lakehouse no Databricks (Bronze, Silver, Gold) com dados abertos da Câmara dos Deputados.

## Chave da Silver (`camara.silver.despesas`)

Grão: **1 linha = 1 lançamento de despesa** (documento + parcela de um deputado).

Nesta fonte, um mesmo documento pode ter vários lançamentos que se distinguem apenas pelo valor:
por exemplo, a emissão de uma passagem aérea e o seu estorno no mesmo bilhete. Nenhuma combinação
de colunas sem `valorLiquido` é única. Por isso a chave adotada tem 7 campos:

`numeroDeputadoID, idDocumento, numero, parcela, mes, valorLiquido, lote` → `chave_despesa` (sha2-256)

As colunas de versão, que geram `UPDATE` no `MERGE`, são `valor_glosa`, `valor_restituicao`,
`data_pagamento_restituicao` e as flags de data quality.
