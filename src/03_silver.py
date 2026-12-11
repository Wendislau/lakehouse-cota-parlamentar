# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: contrato da tabela e MERGE idempotente
# MAGIC
# MAGIC Transforma os registros crus de `camara.bronze.cota_raw` em `camara.silver.despesas`:
# MAGIC tipos corretos, nomes em snake_case, chave técnica e carga incremental via `MERGE`.
# MAGIC
# MAGIC ### Grão
# MAGIC **1 linha = 1 lançamento de despesa**: um documento (ou parcela de documento) de um deputado,
# MAGIC como publicado pela Câmara. Estornos (valor negativo) são lançamentos próprios.
# MAGIC
# MAGIC ### Escopo
# MAGIC Entram **todos os tipos de despesa** do ano (sem filtro por subcota). Inclusive TELEFONIA
# MAGIC com `idDocumento = 0` e valores negativos, que são lançamentos legítimos da fonte.
# MAGIC
# MAGIC ### Parâmetro
# MAGIC - **`ano`** (padrão `2025`): processa apenas os arquivos da landing desse ano.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano de referência")
ano = int(dbutils.widgets.get("ano"))

BRONZE = "camara.bronze.cota_raw"
SILVER = "camara.silver.despesas"
print(f"Ano: {ano}\nOrigem: {BRONZE}\nDestino: {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Decisão da chave (`chave_despesa`)
# MAGIC
# MAGIC Testes de unicidade na bronze de 2025 (209.097 linhas): grupos repetidos por chave candidata.
# MAGIC
# MAGIC | Chave candidata | Grupos repetidos |
# MAGIC |---|---|
# MAGIC | `idDocumento` | 6.891 |
# MAGIC | `numeroDeputadoID, idDocumento, parcela` | 7.419 |
# MAGIC | `numeroDeputadoID, idDocumento, numero, parcela, mes` | 6.195 |
# MAGIC | (5 campos) + `lote` | 6.195 |
# MAGIC | (5 campos) + `lote, ressarcimento` | 6.195 |
# MAGIC | (5 campos) + `lote, numeroSubCota, cnpjCPF` | 6.162 |
# MAGIC | **(5 campos) + `valorLiquido, lote`** | **0** |
# MAGIC
# MAGIC Nenhuma combinação sem `valorLiquido` é única. Nesta fonte **um mesmo documento pode ter vários
# MAGIC lançamentos que só se distinguem pelo valor**: por exemplo, a emissão de uma passagem aérea
# MAGIC (`+560,47`) e o seu estorno (`-560,47`) no mesmo bilhete, mesmo mês e mesma parcela.
# MAGIC 98% desses casos são `PASSAGEM AÉREA - SIGEPA`.
# MAGIC
# MAGIC **Chave adotada (7 campos):** `numeroDeputadoID, idDocumento, numero, parcela, mes, valorLiquido, lote`,
# MAGIC materializada como `chave_despesa = sha2(...)`.
# MAGIC
# MAGIC **Colunas de versão** (o que pode mudar num mesmo lançamento e gera `UPDATE`):
# MAGIC `valor_glosa`, `valor_restituicao`, `data_pagamento_restituicao` (além das flags de qualidade).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def txt(coluna):
    """String crua da bronze -> string limpa; vazio vira nulo."""
    return F.nullif(F.trim(F.col(coluna)), F.lit(""))


def dec(coluna):
    return F.expr(f"try_cast(nullif(trim({coluna}), '') AS DECIMAL(12,2))")


def inteiro(coluna, tipo="INT"):
    return F.expr(f"try_cast(nullif(trim({coluna}), '') AS {tipo})")


def ts(coluna):
    return F.expr(f"try_to_timestamp(nullif(trim({coluna}), ''))")


bronze_ano = spark.table(BRONZE).where(F.col("source_file").contains(f"/ano={ano}/"))
total_bronze = bronze_ano.count()

tipada = bronze_ano.select(
    inteiro("numeroDeputadoID").alias("id_deputado"),
    txt("nomeParlamentar").alias("nome_parlamentar"),
    txt("siglaUF").alias("sigla_uf"),
    txt("siglaPartido").alias("sigla_partido"),
    inteiro("legislatura").alias("legislatura"),
    inteiro("numeroSubCota").alias("cod_subcota"),
    txt("descricao").alias("tipo_despesa"),
    txt("descricaoEspecificacao").alias("especificacao"),
    txt("fornecedor").alias("fornecedor"),
    F.nullif(F.regexp_replace(F.col("cnpjCPF"), "[^0-9]", ""), F.lit("")).alias("cnpj_cpf_fornecedor"),
    txt("numero").alias("num_documento"),
    txt("tipoDocumento").alias("tipo_documento"),
    ts("dataEmissao").alias("data_emissao"),
    dec("valorDocumento").alias("valor_documento"),
    dec("valorGlosa").alias("valor_glosa"),
    dec("valorLiquido").alias("valor_liquido"),
    dec("restituicao").alias("valor_restituicao"),
    inteiro("mes").alias("mes"),
    inteiro("ano").alias("ano"),
    inteiro("parcela").alias("parcela"),
    txt("passageiro").alias("passageiro"),
    txt("trecho").alias("trecho"),
    txt("lote").alias("lote"),
    txt("ressarcimento").alias("ressarcimento"),
    ts("datPagamentoRestituicao").alias("data_pagamento_restituicao"),
    inteiro("idDocumento", "BIGINT").alias("id_documento"),
    txt("urlDocumento").alias("url_documento"),
    F.col("ingest_at"),
    F.col("source_file"),
)

# Chave técnica: hash dos 7 campos já normalizados (nulo vira string vazia para não anular o hash)
campos_chave = ["id_deputado", "id_documento", "num_documento", "parcela", "mes", "valor_liquido", "lote"]
tipada = tipada.withColumn(
    "chave_despesa",
    F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in campos_chave]), 256),
).withColumn("is_estorno", F.col("valor_liquido") < 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deduplicação do lote de origem
# MAGIC Se a mesma chave chegar mais de uma vez (reprocessamento de arquivo), fica a versão com o
# MAGIC maior `ingest_at`.

# COMMAND ----------

janela = Window.partitionBy("chave_despesa").orderBy(F.col("ingest_at").desc())
dedup = tipada.withColumn("_rn", F.row_number().over(janela)).where("_rn = 1").drop("_rn")
total_dedup = dedup.count()
descartadas = total_bronze - total_dedup

print(f"Linhas na bronze ({ano}):        {total_bronze:,}")
print(f"Linhas após deduplicar:          {total_dedup:,}")
print(f"Descartadas (chave repetida no lote, mantido o maior ingest_at): {descartadas:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Flags de qualidade
# MAGIC As regras de data quality entram na etapa 4. As colunas já fazem parte do contrato.

# COMMAND ----------

origem = (
    dedup.withColumn("dq_data_suspeita", F.lit(None).cast("boolean"))
    .withColumn("dq_valor_atipico", F.lit(None).cast("boolean"))
    .withColumn("dq_documento_invalido", F.lit(None).cast("boolean"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contrato da tabela Silver

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  chave_despesa STRING NOT NULL COMMENT 'Chave técnica: sha2-256 de id_deputado, id_documento, num_documento, parcela, mes, valor_liquido, lote',
  id_deputado INT COMMENT 'Identificador do deputado na Câmara (numeroDeputadoID)',
  nome_parlamentar STRING COMMENT 'Nome parlamentar do deputado',
  sigla_uf STRING COMMENT 'UF pela qual o deputado foi eleito',
  sigla_partido STRING COMMENT 'Partido do deputado no momento da despesa',
  legislatura INT COMMENT 'Ano de início da legislatura',
  cod_subcota INT COMMENT 'Código da subcota (tipo de despesa) da CEAP',
  tipo_despesa STRING COMMENT 'Descrição do tipo de despesa (subcota)',
  especificacao STRING COMMENT 'Especificação da subcota, quando houver',
  fornecedor STRING COMMENT 'Nome do fornecedor ou prestador do serviço',
  cnpj_cpf_fornecedor STRING COMMENT 'CNPJ (14 dígitos) ou CPF (11 dígitos) do fornecedor, somente números',
  num_documento STRING COMMENT 'Número do documento fiscal (ou bilhete)',
  tipo_documento STRING COMMENT 'Código do tipo de documento fiscal informado pela Câmara',
  data_emissao TIMESTAMP COMMENT 'Data de emissão do documento',
  valor_documento DECIMAL(12,2) COMMENT 'Valor bruto do documento, em R$',
  valor_glosa DECIMAL(12,2) COMMENT 'Valor glosado (não reembolsado) pela Câmara, em R$',
  valor_liquido DECIMAL(12,2) COMMENT 'Valor líquido reembolsado (documento - glosa), em R$; negativo indica estorno',
  valor_restituicao DECIMAL(12,2) COMMENT 'Valor restituído pelo deputado à Câmara, em R$',
  mes INT COMMENT 'Mês de competência do lançamento',
  ano INT COMMENT 'Ano de competência do lançamento',
  parcela INT COMMENT 'Número da parcela (0 quando não parcelado)',
  passageiro STRING COMMENT 'Passageiro, em despesas com passagens',
  trecho STRING COMMENT 'Trecho da viagem, em despesas com passagens',
  lote STRING COMMENT 'Lote de processamento da Câmara',
  ressarcimento STRING COMMENT 'Identificador de ressarcimento informado pela Câmara',
  data_pagamento_restituicao TIMESTAMP COMMENT 'Data do pagamento da restituição, quando houver',
  id_documento BIGINT COMMENT 'Identificador do documento na Câmara (0 em lançamentos de TELEFONIA/ramal)',
  url_documento STRING COMMENT 'URL da imagem do documento fiscal',
  is_estorno BOOLEAN COMMENT 'Verdadeiro quando valor_liquido < 0 (estorno/crédito)',
  dq_data_suspeita BOOLEAN COMMENT 'DQ R2: data de emissão futura, fora de [ano-1, ano] ou nula fora de TELEFONIA',
  dq_valor_atipico BOOLEAN COMMENT 'DQ R3: valor_liquido fora da faixa esperada',
  dq_documento_invalido BOOLEAN COMMENT 'DQ R4: CNPJ/CPF preenchido sem 11 ou 14 dígitos',
  ingest_at TIMESTAMP COMMENT 'Momento da ingestão na bronze',
  source_file STRING COMMENT 'Arquivo de origem na landing',
  atualizado_em TIMESTAMP COMMENT 'Momento do último INSERT/UPDATE desta linha na silver'
)
COMMENT 'Silver da Cota Parlamentar (CEAP): 1 linha = 1 lançamento de despesa de um deputado, tipado e com flags de qualidade. Carga via MERGE idempotente por chave_despesa.'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE idempotente
# MAGIC - `ON chave_despesa`
# MAGIC - `WHEN MATCHED` e alguma coluna de versão mudou (comparação null-safe `<=>`): `UPDATE`
# MAGIC - `WHEN NOT MATCHED`: `INSERT`
# MAGIC
# MAGIC Reexecutar com os mesmos dados não altera nenhuma linha.

# COMMAND ----------

origem.createOrReplaceTempView("origem_despesas")

colunas = [c for c in spark.table(SILVER).columns if c != "atualizado_em"]
versao = ["valor_glosa", "valor_restituicao", "data_pagamento_restituicao",
          "dq_data_suspeita", "dq_valor_atipico", "dq_documento_invalido"]

mudou = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in versao)
set_update = ", ".join(f"t.{c} = s.{c}" for c in colunas if c != "chave_despesa")
lista_insert = ", ".join(colunas)
valores_insert = ", ".join(f"s.{c}" for c in colunas)

resultado = spark.sql(f"""
MERGE INTO {SILVER} t
USING origem_despesas s
ON t.chave_despesa = s.chave_despesa
WHEN MATCHED AND ({mudou}) THEN
  UPDATE SET {set_update}, t.atualizado_em = current_timestamp()
WHEN NOT MATCHED THEN
  INSERT ({lista_insert}, atualizado_em) VALUES ({valores_insert}, current_timestamp())
""")
display(resultado)
metricas = resultado.first().asDict()
print("Métricas do MERGE:", metricas)

# COMMAND ----------

ultimo = spark.sql(f"DESCRIBE HISTORY {SILVER} LIMIT 1").select("version", "operation", "operationMetrics").first()
print(f"Versão {ultimo.version} · {ultimo.operation}")
for k in ("numSourceRows", "numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsMatchedUpdated", "numOutputRows"):
    if k in ultimo.operationMetrics:
        print(f"  {k}: {ultimo.operationMetrics[k]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência: Silver = Bronze deduplicada

# COMMAND ----------

total_silver = spark.table(SILVER).where(F.col("source_file").contains(f"/ano={ano}/")).count()
print(f"Bronze ({ano}):            {total_bronze:,}")
print(f"Descartadas na dedup:      {descartadas:,}")
print(f"Bronze após dedup:         {total_dedup:,}")
print(f"Silver ({ano}):            {total_silver:,}")
assert total_silver == total_dedup, f"Divergência: silver={total_silver} esperado={total_dedup}"
print("OK: Silver = Bronze deduplicada")
