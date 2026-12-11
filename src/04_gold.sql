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
-- MAGIC | `camara.gold.gasto_partido_uf_mes` | quanto cada partido e cada UF gasta, mês a mês |
-- MAGIC | `camara.gold.fornecedores_por_tipo` | quem recebe em cada tipo de despesa (ranking completo) |
-- MAGIC | `camara.gold.ranking_deputados` | quais deputados mais usam a cota no ano |
-- MAGIC | `camara.gold.gasto_detalhado` | base do painel: todas as dimensões juntas, para os filtros |
-- MAGIC
-- MAGIC ## Escopo
-- MAGIC - Entram **todas as linhas da Silver** do ano.
-- MAGIC - **Estornos entram**: o valor líquido negativo abate o gasto do mesmo grupo.
-- MAGIC - **Linhas marcadas pelo DQ entram**: as flags `dq_*` marcam, não excluem.
-- MAGIC - Lançamentos sem partido são das **lideranças** (ex.: *Liderança do PT*, *Liderança do Governo*):
-- MAGIC   aparecem como `SEM PARTIDO`, com UF `NA`. Em 2025 são 937 linhas, e nenhuma fica sem UF.
-- MAGIC   A contagem é recalculada no fim deste notebook.
-- MAGIC
-- MAGIC ### Parâmetro
-- MAGIC - **`ano`** (padrão `2025`), usado como `:ano`.

-- COMMAND ----------

CREATE WIDGET TEXT ano DEFAULT "2025";

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS camara.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Gasto por partido, UF e mês

-- COMMAND ----------

CREATE OR REPLACE TABLE camara.gold.gasto_partido_uf_mes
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
FROM camara.silver.despesas
WHERE ano = CAST(:ano AS INT)
GROUP BY ALL;

COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.ano IS 'Ano de competência';
COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.mes IS 'Mês de competência';
COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.sigla_partido IS 'Partido do deputado (SEM PARTIDO para lideranças)';
COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.sigla_uf IS 'UF do deputado (NA para lideranças)';
COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.qtd_lancamentos IS 'Quantidade de lançamentos (inclui estornos)';
COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.qtd_deputados IS 'Deputados distintos com lançamento no grupo';
COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.valor_liquido_total IS 'Soma do valor líquido, em R$ (estornos abatem)';
COMMENT ON COLUMN camara.gold.gasto_partido_uf_mes.ticket_medio IS 'valor_liquido_total / qtd_lancamentos, em R$';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Fornecedores por tipo de despesa
-- MAGIC Sem corte de top N, para que a soma bata com a Silver. Quem consome filtra `ranking_no_tipo <= 10`.

-- COMMAND ----------

CREATE OR REPLACE TABLE camara.gold.fornecedores_por_tipo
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
  FROM camara.silver.despesas
  WHERE ano = CAST(:ano AS INT)
  GROUP BY ano, tipo_despesa, cnpj_cpf_fornecedor
);

COMMENT ON COLUMN camara.gold.fornecedores_por_tipo.ano IS 'Ano de competência';
COMMENT ON COLUMN camara.gold.fornecedores_por_tipo.tipo_despesa IS 'Tipo de despesa (subcota)';
COMMENT ON COLUMN camara.gold.fornecedores_por_tipo.cnpj_cpf_fornecedor IS 'CNPJ ou CPF do fornecedor, somente números';
COMMENT ON COLUMN camara.gold.fornecedores_por_tipo.fornecedor IS 'Nome do fornecedor (max entre as grafias encontradas)';
COMMENT ON COLUMN camara.gold.fornecedores_por_tipo.qtd_lancamentos IS 'Quantidade de lançamentos (inclui estornos)';
COMMENT ON COLUMN camara.gold.fornecedores_por_tipo.valor_liquido_total IS 'Soma do valor líquido, em R$ (estornos abatem)';
COMMENT ON COLUMN camara.gold.fornecedores_por_tipo.ranking_no_tipo IS 'Posição do fornecedor por valor dentro do tipo (dense_rank, 1 = maior)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Ranking de deputados

-- COMMAND ----------

CREATE OR REPLACE TABLE camara.gold.ranking_deputados
COMMENT 'Gold: ranking anual de deputados (e lideranças) por uso da cota parlamentar.'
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
  FROM camara.silver.despesas
  WHERE ano = CAST(:ano AS INT)
  GROUP BY ano, id_deputado
);

COMMENT ON COLUMN camara.gold.ranking_deputados.ano IS 'Ano de competência';
COMMENT ON COLUMN camara.gold.ranking_deputados.id_deputado IS 'Identificador do deputado na Câmara';
COMMENT ON COLUMN camara.gold.ranking_deputados.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN camara.gold.ranking_deputados.sigla_partido IS 'Partido no último mês com lançamento no ano';
COMMENT ON COLUMN camara.gold.ranking_deputados.sigla_uf IS 'UF do deputado';
COMMENT ON COLUMN camara.gold.ranking_deputados.valor_liquido_total IS 'Soma do valor líquido no ano, em R$';
COMMENT ON COLUMN camara.gold.ranking_deputados.qtd_lancamentos IS 'Quantidade de lançamentos no ano';
COMMENT ON COLUMN camara.gold.ranking_deputados.ranking IS 'Posição por valor no ano (dense_rank, 1 = maior gasto)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Gasto detalhado (base do painel)
-- MAGIC Agregação por mês, partido, UF, tipo, deputado e fornecedor. É a base do painel AI/BI:
-- MAGIC como guarda todas as dimensões, os filtros do painel (UF, partido, tipo, mês) valem para todos
-- MAGIC os gráficos e indicadores.

-- COMMAND ----------

CREATE OR REPLACE TABLE camara.gold.gasto_detalhado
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
FROM camara.silver.despesas
WHERE ano = CAST(:ano AS INT)
GROUP BY ano, mes, coalesce(sigla_partido, 'SEM PARTIDO'), coalesce(sigla_uf, 'SEM UF'), tipo_despesa, id_deputado, cnpj_cpf_fornecedor;

COMMENT ON COLUMN camara.gold.gasto_detalhado.ano IS 'Ano de competência';
COMMENT ON COLUMN camara.gold.gasto_detalhado.mes IS 'Mês de competência';
COMMENT ON COLUMN camara.gold.gasto_detalhado.sigla_partido IS 'Partido do deputado no mês (SEM PARTIDO para lideranças)';
COMMENT ON COLUMN camara.gold.gasto_detalhado.sigla_uf IS 'UF do deputado (NA para lideranças)';
COMMENT ON COLUMN camara.gold.gasto_detalhado.tipo_despesa IS 'Tipo de despesa (subcota)';
COMMENT ON COLUMN camara.gold.gasto_detalhado.id_deputado IS 'Identificador do deputado na Câmara';
COMMENT ON COLUMN camara.gold.gasto_detalhado.nome_parlamentar IS 'Nome parlamentar';
COMMENT ON COLUMN camara.gold.gasto_detalhado.cnpj_cpf_fornecedor IS 'CNPJ ou CPF do fornecedor, somente números';
COMMENT ON COLUMN camara.gold.gasto_detalhado.qtd_lancamentos IS 'Quantidade de lançamentos (inclui estornos)';
COMMENT ON COLUMN camara.gold.gasto_detalhado.valor_liquido_total IS 'Soma do valor líquido, em R$ (estornos abatem)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Linhas sem partido ou sem UF

-- COMMAND ----------

SELECT
  count_if(sigla_partido IS NULL) AS linhas_sem_partido,
  count_if(sigla_uf IS NULL)      AS linhas_sem_uf,
  count(*)                        AS linhas_silver
FROM camara.silver.despesas
WHERE ano = CAST(:ano AS INT);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Conferência: Σ Gold = Σ Silver

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW conferencia_gold AS
WITH s  AS (SELECT sum(valor_liquido) AS valor, count(*) AS qtd FROM camara.silver.despesas WHERE ano = CAST(:ano AS INT)),
     g1 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM camara.gold.gasto_partido_uf_mes WHERE ano = CAST(:ano AS INT)),
     g2 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM camara.gold.fornecedores_por_tipo WHERE ano = CAST(:ano AS INT)),
     g3 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM camara.gold.ranking_deputados WHERE ano = CAST(:ano AS INT)),
     g4 AS (SELECT sum(valor_liquido_total) AS valor, sum(qtd_lancamentos) AS qtd FROM camara.gold.gasto_detalhado WHERE ano = CAST(:ano AS INT))
SELECT
  s.valor  AS silver_valor,         s.qtd  AS silver_qtd,
  g1.valor AS partido_uf_mes_valor, g1.qtd AS partido_uf_mes_qtd,
  g2.valor AS fornecedores_valor,   g2.qtd AS fornecedores_qtd,
  g3.valor AS deputados_valor,      g3.qtd AS deputados_qtd,
  g4.valor AS detalhado_valor,      g4.qtd AS detalhado_qtd
FROM s, g1, g2, g3, g4;

-- COMMAND ----------

SELECT * FROM conferencia_gold;

-- COMMAND ----------

SELECT
  assert_true(partido_uf_mes_valor = silver_valor AND partido_uf_mes_qtd = silver_qtd, 'gasto_partido_uf_mes diverge da Silver') AS ok_partido_uf_mes,
  assert_true(fornecedores_valor   = silver_valor AND fornecedores_qtd   = silver_qtd, 'fornecedores_por_tipo diverge da Silver') AS ok_fornecedores,
  assert_true(deputados_valor      = silver_valor AND deputados_qtd      = silver_qtd, 'ranking_deputados diverge da Silver')    AS ok_deputados,
  assert_true(detalhado_valor      = silver_valor AND detalhado_qtd      = silver_qtd, 'gasto_detalhado diverge da Silver')      AS ok_detalhado
FROM conferencia_gold;
