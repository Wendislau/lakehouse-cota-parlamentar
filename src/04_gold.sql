-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold: KPIs da cota parlamentar
-- MAGIC
-- MAGIC ## Pergunta de negócio
-- MAGIC > **Como os deputados usam a cota parlamentar: em que tipos de despesa, com quais fornecedores
-- MAGIC > e como isso varia por partido e por UF ao longo do ano?**
-- MAGIC
-- MAGIC | Tabela | Responde |
-- MAGIC |---|---|
-- MAGIC | `gold.gasto_partido_uf_mes` | quanto cada partido e cada UF gasta, mês a mês |
-- MAGIC | `gold.fornecedores_por_tipo` | quem recebe em cada tipo de despesa (ranking completo) |
-- MAGIC | `gold.ranking_deputados` | quais deputados mais usam a cota no ano |
-- MAGIC | `gold.gasto_detalhado` | base do painel: todas as dimensões juntas, para os filtros |
-- MAGIC
-- MAGIC ## Escopo
-- MAGIC - Entram **todas as linhas da Silver** do ano.
-- MAGIC - **Estornos entram**: o valor líquido negativo abate o gasto do mesmo grupo.
-- MAGIC - **Linhas marcadas pelo DQ entram**: as flags `dq_*` marcam, não excluem.
-- MAGIC - A fonte é a API REST, que lista despesas por deputado: as **lideranças partidárias** não entram.
-- MAGIC   Deputado sem partido no último status aparece como `SEM PARTIDO`; a contagem é recalculada no
-- MAGIC   fim deste notebook.
-- MAGIC
-- MAGIC ### Parâmetros
-- MAGIC - **`ano`** (padrão `2025`), usado como `:ano`.
-- MAGIC - **`catalogo`** (padrão `camara_api`): `USE CATALOG`; as tabelas são referenciadas como `silver.*` e `gold.*`.

-- COMMAND ----------

CREATE WIDGET TEXT ano DEFAULT "2025";

-- COMMAND ----------

CREATE WIDGET TEXT catalogo DEFAULT "camara_api";

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalogo);

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Gasto por partido, UF e mês

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.gasto_partido_uf_mes
COMMENT 'Gold: gasto da cota parlamentar por partido, UF e mês. Todas as linhas da Silver, estornos incluídos.'
AS
SELECT
  ano,
  mes,
  coalesce(sigla_partido, 'SEM PARTIDO')               AS sigla_partido,
  coalesce(sigla_uf, 'SEM UF')                         AS sigla_uf,
  count(*)                                             AS qtd_lancamentos,
  count(DISTINCT id_deputado)                          AS qtd_deputados,
  CAST(sum(valor_liquido) AS DECIMAL(18,2))            AS valor_liquido_total,
  CAST(sum(valor_liquido) / count(*) AS DECIMAL(18,2)) AS ticket_medio
FROM silver.despesas
WHERE ano = CAST(:ano AS INT)
GROUP BY ALL;

COMMENT ON COLUMN gold.gasto_partido_uf_mes.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.gasto_partido_uf_mes.mes IS 'Mês de competência';
COMMENT ON COLUMN gold.gasto_partido_uf_mes.sigla_partido IS 'Partido do deputado no último status da API (SEM PARTIDO quando não há)';
COMMENT ON COLUMN gold.gasto_partido_uf_mes.sigla_uf IS 'UF do deputado no último status da API';
COMMENT ON COLUMN gold.gasto_partido_uf_mes.qtd_lancamentos IS 'Quantidade de lançamentos (inclui estornos)';
COMMENT ON COLUMN gold.gasto_partido_uf_mes.qtd_deputados IS 'Deputados distintos com lançamento no grupo';
COMMENT ON COLUMN gold.gasto_partido_uf_mes.valor_liquido_total IS 'Soma do valor líquido, em R$ (estornos abatem)';
COMMENT ON COLUMN gold.gasto_partido_uf_mes.ticket_medio IS 'valor_liquido_total / qtd_lancamentos, em R$';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Fornecedores por tipo de despesa
-- MAGIC Sem corte de top N, para que a soma bata com a Silver. Quem consome filtra `ranking_no_tipo <= 10`.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.fornecedores_por_tipo
COMMENT 'Gold: fornecedores da cota parlamentar por tipo de despesa, com ranking por valor. Sem corte de top N.'
AS
SELECT
  ano,
  tipo_despesa,
  cnpj_cpf_fornecedor,
  fornecedor,
  qtd_lancamentos,
  valor_liquido_total,
  CAST(dense_rank() OVER (PARTITION BY ano, tipo_despesa ORDER BY valor_liquido_total DESC) AS INT) AS ranking_no_tipo
FROM (
  SELECT
    ano,
    tipo_despesa,
    cnpj_cpf_fornecedor,
    max(fornecedor)                           AS fornecedor,
    count(*)                                  AS qtd_lancamentos,
    CAST(sum(valor_liquido) AS DECIMAL(18,2)) AS valor_liquido_total
  FROM silver.despesas
  WHERE ano = CAST(:ano AS INT)
  GROUP BY ano, tipo_despesa, cnpj_cpf_fornecedor
);

COMMENT ON COLUMN gold.fornecedores_por_tipo.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.fornecedores_por_tipo.tipo_despesa IS 'Tipo de despesa (subcota)';
COMMENT ON COLUMN gold.fornecedores_por_tipo.cnpj_cpf_fornecedor IS 'CNPJ ou CPF do fornecedor, somente números';
COMMENT ON COLUMN gold.fornecedores_por_tipo.fornecedor IS 'Nome do fornecedor (max entre as grafias encontradas)';
COMMENT ON COLUMN gold.fornecedores_por_tipo.qtd_lancamentos IS 'Quantidade de lançamentos (inclui estornos)';
COMMENT ON COLUMN gold.fornecedores_por_tipo.valor_liquido_total IS 'Soma do valor líquido, em R$ (estornos abatem)';
COMMENT ON COLUMN gold.fornecedores_por_tipo.ranking_no_tipo IS 'Posição do fornecedor por valor dentro do tipo (dense_rank, 1 = maior)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ranking de deputados

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.ranking_deputados
COMMENT 'Gold: ranking anual de deputados por uso da cota parlamentar.'
AS
SELECT
  ano, id_deputado, nome_parlamentar, sigla_partido, sigla_uf, valor_liquido_total, qtd_lancamentos,
  CAST(dense_rank() OVER (PARTITION BY ano ORDER BY valor_liquido_total DESC) AS INT) AS ranking
FROM (
  SELECT
    ano,
    id_deputado,
    max(nome_parlamentar)                               AS nome_parlamentar,
    coalesce(max_by(sigla_partido, mes), 'SEM PARTIDO') AS sigla_partido,
    coalesce(max(sigla_uf), 'SEM UF')                   AS sigla_uf,
    CAST(sum(valor_liquido) AS DECIMAL(18,2))           AS valor_liquido_total,
    count(*)                                            AS qtd_lancamentos
  FROM silver.despesas
  WHERE ano = CAST(:ano AS INT)
  GROUP BY ano, id_deputado
);

COMMENT ON COLUMN gold.ranking_deputados.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.ranking_deputados.id_deputado IS 'Identificador do deputado na API de Dados Abertos';
COMMENT ON COLUMN gold.ranking_deputados.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN gold.ranking_deputados.sigla_partido IS 'Partido no último mês com lançamento no ano';
COMMENT ON COLUMN gold.ranking_deputados.sigla_uf IS 'UF do deputado';
COMMENT ON COLUMN gold.ranking_deputados.valor_liquido_total IS 'Soma do valor líquido no ano, em R$';
COMMENT ON COLUMN gold.ranking_deputados.qtd_lancamentos IS 'Quantidade de lançamentos no ano';
COMMENT ON COLUMN gold.ranking_deputados.ranking IS 'Posição por valor no ano (dense_rank, 1 = maior gasto)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Gasto detalhado (base do painel)
-- MAGIC Agregação por mês, partido, UF, tipo, deputado e fornecedor. É a base do painel AI/BI:
-- MAGIC como guarda todas as dimensões, os filtros do painel (UF, partido, tipo, mês) valem para todos
-- MAGIC os gráficos e indicadores.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.gasto_detalhado
COMMENT 'Gold: gasto por mês, partido, UF, tipo de despesa, deputado e fornecedor. Base do painel AI/BI.'
AS
SELECT
  ano,
  mes,
  coalesce(sigla_partido, 'SEM PARTIDO')    AS sigla_partido,
  coalesce(sigla_uf, 'SEM UF')              AS sigla_uf,
  tipo_despesa,
  id_deputado,
  max(nome_parlamentar)                     AS nome_parlamentar,
  cnpj_cpf_fornecedor,
  count(*)                                  AS qtd_lancamentos,
  CAST(sum(valor_liquido) AS DECIMAL(18,2)) AS valor_liquido_total
FROM silver.despesas
WHERE ano = CAST(:ano AS INT)
GROUP BY ano, mes, coalesce(sigla_partido, 'SEM PARTIDO'), coalesce(sigla_uf, 'SEM UF'), tipo_despesa, id_deputado, cnpj_cpf_fornecedor;

COMMENT ON COLUMN gold.gasto_detalhado.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.gasto_detalhado.mes IS 'Mês de competência';
COMMENT ON COLUMN gold.gasto_detalhado.sigla_partido IS 'Partido do deputado no último status da API (SEM PARTIDO quando não há)';
COMMENT ON COLUMN gold.gasto_detalhado.sigla_uf IS 'UF do deputado no último status da API';
COMMENT ON COLUMN gold.gasto_detalhado.tipo_despesa IS 'Tipo de despesa (subcota)';
COMMENT ON COLUMN gold.gasto_detalhado.id_deputado IS 'Identificador do deputado na API de Dados Abertos';
COMMENT ON COLUMN gold.gasto_detalhado.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN gold.gasto_detalhado.cnpj_cpf_fornecedor IS 'CNPJ ou CPF do fornecedor, somente números';
COMMENT ON COLUMN gold.gasto_detalhado.qtd_lancamentos IS 'Quantidade de lançamentos (inclui estornos)';
COMMENT ON COLUMN gold.gasto_detalhado.valor_liquido_total IS 'Soma do valor líquido, em R$ (estornos abatem)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Concentração por fornecedor (pontos de atenção)
-- MAGIC Grão: ano × deputado × fornecedor (CNPJ/CPF). Mostra quanto do gasto anual de cada deputado vai
-- MAGIC para cada fornecedor. `pct_do_deputado` só é calculado quando o total do deputado é positivo.
-- MAGIC Concentração alta é um **ponto de atenção, não uma irregularidade**: contratos de divulgação ou
-- MAGIC aluguel de escritório, por exemplo, costumam ter um único fornecedor.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.concentracao_fornecedor
COMMENT 'Gold: gasto anual de cada deputado por fornecedor, com a participação do fornecedor no total do deputado.'
AS
WITH base AS (
  SELECT
    ano,
    id_deputado,
    cnpj_cpf_fornecedor,
    max(fornecedor)                           AS fornecedor,
    max_by(tipo_despesa, valor_liquido)       AS tipo_principal,
    count(*)                                  AS qtd_lancamentos,
    CAST(sum(valor_liquido) AS DECIMAL(18,2)) AS valor_liquido_total
  FROM silver.despesas
  WHERE ano = CAST(:ano AS INT)
  GROUP BY ano, id_deputado, cnpj_cpf_fornecedor
),
dep AS (
  SELECT ano, id_deputado, nome_parlamentar, sigla_partido, sigla_uf, valor_liquido_total AS valor_total_deputado
  FROM gold.ranking_deputados
  WHERE ano = CAST(:ano AS INT)
)
SELECT
  b.ano, b.id_deputado, d.nome_parlamentar, d.sigla_partido, d.sigla_uf,
  b.cnpj_cpf_fornecedor, b.fornecedor, b.tipo_principal, b.qtd_lancamentos, b.valor_liquido_total,
  d.valor_total_deputado,
  CASE WHEN d.valor_total_deputado > 0
       THEN CAST(b.valor_liquido_total / d.valor_total_deputado AS DECIMAL(9,6)) END AS pct_do_deputado,
  CAST(row_number() OVER (PARTITION BY b.ano, b.id_deputado
                          ORDER BY b.valor_liquido_total DESC, b.cnpj_cpf_fornecedor) AS INT) AS ranking_no_deputado
FROM base b
JOIN dep d ON d.ano = b.ano AND d.id_deputado = b.id_deputado;

COMMENT ON COLUMN gold.concentracao_fornecedor.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.concentracao_fornecedor.id_deputado IS 'Identificador do deputado na API de Dados Abertos';
COMMENT ON COLUMN gold.concentracao_fornecedor.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN gold.concentracao_fornecedor.sigla_partido IS 'Partido do deputado (como em ranking_deputados)';
COMMENT ON COLUMN gold.concentracao_fornecedor.sigla_uf IS 'UF do deputado';
COMMENT ON COLUMN gold.concentracao_fornecedor.cnpj_cpf_fornecedor IS 'CNPJ ou CPF do fornecedor, somente números (nulo quando a fonte não informa)';
COMMENT ON COLUMN gold.concentracao_fornecedor.fornecedor IS 'Nome do fornecedor';
COMMENT ON COLUMN gold.concentracao_fornecedor.tipo_principal IS 'Tipo de despesa do maior lançamento com esse fornecedor';
COMMENT ON COLUMN gold.concentracao_fornecedor.qtd_lancamentos IS 'Quantidade de lançamentos do deputado com o fornecedor no ano';
COMMENT ON COLUMN gold.concentracao_fornecedor.valor_liquido_total IS 'Soma do valor líquido do deputado com o fornecedor no ano, em R$';
COMMENT ON COLUMN gold.concentracao_fornecedor.valor_total_deputado IS 'Gasto total do deputado no ano, em R$';
COMMENT ON COLUMN gold.concentracao_fornecedor.pct_do_deputado IS 'Participação do fornecedor no gasto do deputado (0 a 1); nulo se o total do deputado não for positivo';
COMMENT ON COLUMN gold.concentracao_fornecedor.ranking_no_deputado IS 'Posição do fornecedor no gasto do deputado (1 = maior)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Divulgação por mês, com valores redondos
-- MAGIC Só o tipo *Divulgação da atividade parlamentar*. `valor_redondo` soma os lançamentos com valor
-- MAGIC exato em múltiplos de R$ 1.000 (a partir de R$ 1.000), padrão típico de contrato mensal fixo.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.divulgacao_mensal
COMMENT 'Gold: gasto com divulgação da atividade parlamentar por mês, deputado, partido e UF, separando lançamentos em valores redondos (múltiplos de R$ 1.000).'
AS
SELECT
  ano,
  mes,
  coalesce(sigla_partido, 'SEM PARTIDO')    AS sigla_partido,
  coalesce(sigla_uf, 'SEM UF')              AS sigla_uf,
  id_deputado,
  max(nome_parlamentar)                     AS nome_parlamentar,
  count(*)                                  AS qtd_lancamentos,
  CAST(sum(valor_liquido) AS DECIMAL(18,2)) AS valor_liquido_total,
  CAST(count_if(valor_liquido >= 1000 AND valor_liquido % 1000 = 0) AS BIGINT) AS qtd_redondo,
  CAST(coalesce(sum(CASE WHEN valor_liquido >= 1000 AND valor_liquido % 1000 = 0 THEN valor_liquido END), 0) AS DECIMAL(18,2)) AS valor_redondo
FROM silver.despesas
WHERE ano = CAST(:ano AS INT) AND tipo_despesa = 'DIVULGAÇÃO DA ATIVIDADE PARLAMENTAR.'
GROUP BY ano, mes, coalesce(sigla_partido, 'SEM PARTIDO'), coalesce(sigla_uf, 'SEM UF'), id_deputado;

COMMENT ON COLUMN gold.divulgacao_mensal.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.divulgacao_mensal.id_deputado IS 'Identificador do deputado na API de Dados Abertos';
COMMENT ON COLUMN gold.divulgacao_mensal.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN gold.divulgacao_mensal.mes IS 'Mês de competência';
COMMENT ON COLUMN gold.divulgacao_mensal.sigla_partido IS 'Partido do deputado no último status da API (SEM PARTIDO quando não há)';
COMMENT ON COLUMN gold.divulgacao_mensal.sigla_uf IS 'UF do deputado no último status da API';
COMMENT ON COLUMN gold.divulgacao_mensal.qtd_lancamentos IS 'Quantidade de lançamentos de divulgação (inclui estornos)';
COMMENT ON COLUMN gold.divulgacao_mensal.valor_liquido_total IS 'Soma do valor líquido de divulgação, em R$';
COMMENT ON COLUMN gold.divulgacao_mensal.qtd_redondo IS 'Lançamentos com valor exato em múltiplos de R$ 1.000';
COMMENT ON COLUMN gold.divulgacao_mensal.valor_redondo IS 'Soma dos lançamentos com valor exato em múltiplos de R$ 1.000, em R$';
-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Divulgação por valor exato
-- MAGIC Quantas vezes cada valor exato aparece nos lançamentos de divulgação, por deputado. Mostra os
-- MAGIC valores redondos que se repetem (R$ 1.000, R$ 2.000, R$ 5.000...).

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.divulgacao_valores
COMMENT 'Gold: lançamentos de divulgação da atividade parlamentar por deputado e valor exato do lançamento.'
AS
SELECT
  ano,
  coalesce(sigla_partido, 'SEM PARTIDO')    AS sigla_partido,
  coalesce(sigla_uf, 'SEM UF')              AS sigla_uf,
  id_deputado,
  max(nome_parlamentar)                     AS nome_parlamentar,
  valor_liquido                             AS valor_lancamento,
  valor_liquido >= 1000 AND valor_liquido % 1000 = 0 AS redondo,
  count(*)                                  AS qtd_lancamentos,
  CAST(sum(valor_liquido) AS DECIMAL(18,2)) AS valor_liquido_total
FROM silver.despesas
WHERE ano = CAST(:ano AS INT) AND tipo_despesa = 'DIVULGAÇÃO DA ATIVIDADE PARLAMENTAR.'
GROUP BY ano, coalesce(sigla_partido, 'SEM PARTIDO'), coalesce(sigla_uf, 'SEM UF'), id_deputado, valor_liquido;

COMMENT ON COLUMN gold.divulgacao_valores.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.divulgacao_valores.sigla_partido IS 'Partido do deputado no último status da API (SEM PARTIDO quando não há)';
COMMENT ON COLUMN gold.divulgacao_valores.sigla_uf IS 'UF do deputado no último status da API';
COMMENT ON COLUMN gold.divulgacao_valores.id_deputado IS 'Identificador do deputado na API de Dados Abertos';
COMMENT ON COLUMN gold.divulgacao_valores.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN gold.divulgacao_valores.valor_lancamento IS 'Valor líquido exato do lançamento, em R$';
COMMENT ON COLUMN gold.divulgacao_valores.redondo IS 'Verdadeiro quando o valor é múltiplo exato de R$ 1.000 (a partir de R$ 1.000)';
COMMENT ON COLUMN gold.divulgacao_valores.qtd_lancamentos IS 'Quantidade de lançamentos do deputado com esse valor exato';
COMMENT ON COLUMN gold.divulgacao_valores.valor_liquido_total IS 'Soma desses lançamentos, em R$';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Combustível por dia da semana
-- MAGIC Dia da semana da data do documento (`data_emissao`) nos lançamentos de combustível.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.combustivel_dia_semana
COMMENT 'Gold: lançamentos de combustíveis e lubrificantes por deputado e dia da semana da emissão do documento.'
AS
SELECT
  ano,
  coalesce(sigla_partido, 'SEM PARTIDO')    AS sigla_partido,
  coalesce(sigla_uf, 'SEM UF')              AS sigla_uf,
  id_deputado,
  max(nome_parlamentar)                     AS nome_parlamentar,
  CAST(CASE WHEN data_emissao IS NOT NULL THEN (dayofweek(data_emissao) + 5) % 7 + 1 END AS INT) AS dia_semana_num,
  coalesce(element_at(array('seg', 'ter', 'qua', 'qui', 'sex', 'sáb', 'dom'), (dayofweek(data_emissao) + 5) % 7 + 1), 'sem data') AS dia_semana,
  count(*)                                  AS qtd_lancamentos,
  CAST(sum(valor_liquido) AS DECIMAL(18,2)) AS valor_liquido_total
FROM silver.despesas
WHERE ano = CAST(:ano AS INT) AND tipo_despesa = 'COMBUSTÍVEIS E LUBRIFICANTES.'
GROUP BY ano, coalesce(sigla_partido, 'SEM PARTIDO'), coalesce(sigla_uf, 'SEM UF'), id_deputado, 6, 7;

COMMENT ON COLUMN gold.combustivel_dia_semana.ano IS 'Ano de competência';
COMMENT ON COLUMN gold.combustivel_dia_semana.sigla_partido IS 'Partido do deputado no último status da API (SEM PARTIDO quando não há)';
COMMENT ON COLUMN gold.combustivel_dia_semana.sigla_uf IS 'UF do deputado no último status da API';
COMMENT ON COLUMN gold.combustivel_dia_semana.id_deputado IS 'Identificador do deputado na API de Dados Abertos';
COMMENT ON COLUMN gold.combustivel_dia_semana.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN gold.combustivel_dia_semana.dia_semana_num IS 'Dia da semana da emissão: 1 = segunda ... 7 = domingo (nulo sem data)';
COMMENT ON COLUMN gold.combustivel_dia_semana.dia_semana IS 'Dia da semana da emissão, abreviado (seg ... dom, ou sem data)';
COMMENT ON COLUMN gold.combustivel_dia_semana.qtd_lancamentos IS 'Quantidade de lançamentos de combustível';
COMMENT ON COLUMN gold.combustivel_dia_semana.valor_liquido_total IS 'Soma do valor líquido, em R$';
-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Linhas sem partido ou sem UF

-- COMMAND ----------

SELECT
  count_if(sigla_partido IS NULL) AS linhas_sem_partido,
  count_if(sigla_uf IS NULL)      AS linhas_sem_uf,
  count(*)                        AS linhas_silver
FROM silver.despesas
WHERE ano = CAST(:ano AS INT);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Conferência: Σ Gold = Σ Silver

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW conferencia_gold AS
WITH s  AS (SELECT sum(valor_liquido) AS valor, count(*) AS qtd FROM silver.despesas WHERE ano = CAST(:ano AS INT)),
     g1 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.gasto_partido_uf_mes WHERE ano = CAST(:ano AS INT)),
     g2 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.fornecedores_por_tipo WHERE ano = CAST(:ano AS INT)),
     g3 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.ranking_deputados WHERE ano = CAST(:ano AS INT)),
     g4 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.gasto_detalhado WHERE ano = CAST(:ano AS INT)),
     g5 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.concentracao_fornecedor WHERE ano = CAST(:ano AS INT)),
     sd AS (SELECT sum(valor_liquido) AS valor, count(*) AS qtd FROM silver.despesas WHERE ano = CAST(:ano AS INT) AND tipo_despesa = 'DIVULGAÇÃO DA ATIVIDADE PARLAMENTAR.'),
     g6 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.divulgacao_mensal WHERE ano = CAST(:ano AS INT)),
     g7 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.divulgacao_valores WHERE ano = CAST(:ano AS INT)),
     sc AS (SELECT sum(valor_liquido) AS valor, count(*) AS qtd FROM silver.despesas WHERE ano = CAST(:ano AS INT) AND tipo_despesa = 'COMBUSTÍVEIS E LUBRIFICANTES.'),
     g8 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM gold.combustivel_dia_semana WHERE ano = CAST(:ano AS INT))
SELECT
  s.valor  AS silver_valor,         s.qtd  AS silver_qtd,
  g1.valor AS partido_uf_mes_valor, g1.qtd AS partido_uf_mes_qtd,
  g2.valor AS fornecedores_valor,   g2.qtd AS fornecedores_qtd,
  g3.valor AS deputados_valor,      g3.qtd AS deputados_qtd,
  g4.valor AS detalhado_valor,      g4.qtd AS detalhado_qtd,
  g5.valor AS concentracao_valor,   g5.qtd AS concentracao_qtd,
  sd.valor AS silver_divulgacao_valor, sd.qtd AS silver_divulgacao_qtd,
  g6.valor AS divulgacao_valor,     g6.qtd AS divulgacao_qtd,
  g7.valor AS valores_valor,        g7.qtd AS valores_qtd,
  sc.valor AS silver_combustivel_valor, sc.qtd AS silver_combustivel_qtd,
  g8.valor AS combustivel_valor,    g8.qtd AS combustivel_qtd
FROM s, g1, g2, g3, g4, g5, sd, g6, g7, sc, g8;

-- COMMAND ----------

SELECT * FROM conferencia_gold;

-- COMMAND ----------

SELECT
  assert_true(partido_uf_mes_valor = silver_valor AND partido_uf_mes_qtd = silver_qtd, 'gasto_partido_uf_mes diverge da Silver') AS ok_partido_uf_mes,
  assert_true(fornecedores_valor   = silver_valor AND fornecedores_qtd   = silver_qtd, 'fornecedores_por_tipo diverge da Silver') AS ok_fornecedores,
  assert_true(deputados_valor      = silver_valor AND deputados_qtd      = silver_qtd, 'ranking_deputados diverge da Silver')    AS ok_deputados,
  assert_true(detalhado_valor      = silver_valor AND detalhado_qtd      = silver_qtd, 'gasto_detalhado diverge da Silver')      AS ok_detalhado,
  assert_true(concentracao_valor   = silver_valor AND concentracao_qtd   = silver_qtd, 'concentracao_fornecedor diverge da Silver') AS ok_concentracao,
  assert_true(divulgacao_valor = silver_divulgacao_valor AND divulgacao_qtd = silver_divulgacao_qtd, 'divulgacao_mensal diverge da Silver (divulgação)') AS ok_divulgacao,
  assert_true(valores_valor = silver_divulgacao_valor AND valores_qtd = silver_divulgacao_qtd, 'divulgacao_valores diverge da Silver (divulgação)') AS ok_valores,
  assert_true(combustivel_valor = silver_combustivel_valor AND combustivel_qtd = silver_combustivel_qtd, 'combustivel_dia_semana diverge da Silver (combustíveis)') AS ok_combustivel
FROM conferencia_gold;
