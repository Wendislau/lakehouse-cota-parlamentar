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
# MAGIC ## Data quality (antes do MERGE)
# MAGIC
# MAGIC | Regra | Verificação | Ação |
# MAGIC |---|---|---|
# MAGIC | **R1** | `chave_despesa` não nula e única no lote | **Falha o Job** (é o contrato da tabela) |
# MAGIC | **R2** | `data_emissao` não futura e com ano em `[ano-1, ano]`; nula só em TELEFONIA e AUXÍLIO-MORADIA | marca `dq_data_suspeita` |
# MAGIC | **R3** | `valor_liquido` entre -50.000 e 200.000 | marca `dq_valor_atipico` |
# MAGIC | **R4** | `cnpj_cpf_fornecedor` com 11 ou 14 dígitos, quando preenchido | marca `dq_documento_invalido` |
# MAGIC
# MAGIC As linhas marcadas **não são descartadas**: continuam na Silver e podem ser filtradas na Gold.
# MAGIC O resultado de cada execução fica em `camara.silver.dq_resultados`.
# MAGIC
# MAGIC **Faixa da R3.** Distribuição de `valor_liquido` em 2025: mín. -61.932,80 · p0,1% -3.447 ·
# MAGIC p1% -1.766 · mediana 252,87 · p99% 14.555 · p99,9% 33.300 · máx. 140.000. Os maiores valores
# MAGIC positivos são todos de *Divulgação da atividade parlamentar*, subcota que de fato concentra
# MAGIC contratos grandes. Por isso o teto de 200.000 foi mantido. No lado negativo, os estornos
# MAGIC costumam ser pequenos, e o piso de -50.000 isola o único estorno muito acima do padrão.
# MAGIC
# MAGIC **Exceções da R2.** Na versão inicial, só TELEFONIA (7.841 linhas) podia ter data nula, e a
# MAGIC R2 marcava 1.694 linhas: 860 com emissão em 2026 e 834 de *Complementação do auxílio-moradia*
# MAGIC sem data. O auxílio-moradia é um reembolso mensal sem documento fiscal com data de emissão,
# MAGIC assim como a telefonia. Por isso também passou a ser exceção permitida, e a R2 caiu para
# MAGIC **860** linhas, que são as datas realmente fora do ano.

# COMMAND ----------

# R1: contrato da chave
r1_nulas = dedup.where(F.col("chave_despesa").isNull()).count()
r1_repetidas = dedup.groupBy("chave_despesa").count().where("count > 1").count()
r1_violacoes = r1_nulas + r1_repetidas

VALOR_MIN, VALOR_MAX = -50000, 200000
# Tipos de despesa que, por natureza, não têm documento com data de emissão
TIPOS_SEM_DATA = ["TELEFONIA", "COMPLEMENTAÇÃO DO AUXÍLIO-MORADIA"]

origem = (
    dedup
    .withColumn(
        "dq_data_suspeita",
        F.when(F.col("data_emissao").isNull(), F.coalesce(~F.col("tipo_despesa").isin(*TIPOS_SEM_DATA), F.lit(True)))
        .otherwise((F.col("data_emissao") > F.current_timestamp()) | ~F.year("data_emissao").between(ano - 1, ano)),
    )
    .withColumn(
        "dq_valor_atipico",
        F.coalesce(~F.col("valor_liquido").between(VALOR_MIN, VALOR_MAX), F.lit(True)),
    )
    .withColumn(
        "dq_documento_invalido",
        F.when(F.col("cnpj_cpf_fornecedor").isNull(), F.lit(False))
        .otherwise(~F.length("cnpj_cpf_fornecedor").isin(11, 14)),
    )
).cache()

contagens = origem.agg(
    F.sum(F.col("dq_data_suspeita").cast("int")).alias("r2"),
    F.sum(F.col("dq_valor_atipico").cast("int")).alias("r3"),
    F.sum(F.col("dq_documento_invalido").cast("int")).alias("r4"),
).first()

resultados_dq = [
    ("R1 chave_despesa nula ou repetida no lote", r1_violacoes, "falha o Job"),
    ("R2 data_emissao futura, fora de [ano-1, ano] ou nula fora de TELEFONIA/AUXÍLIO-MORADIA", int(contagens.r2 or 0), "marca dq_data_suspeita"),
    (f"R3 valor_liquido fora de [{VALOR_MIN}, {VALOR_MAX}]", int(contagens.r3 or 0), "marca dq_valor_atipico"),
    ("R4 cnpj_cpf_fornecedor sem 11 ou 14 dígitos", int(contagens.r4 or 0), "marca dq_documento_invalido"),
]

df_dq = spark.createDataFrame(resultados_dq, "regra STRING, violacoes BIGINT, acao STRING")
display(df_dq)
for regra, violacoes, acao in resultados_dq:
    print(f"{regra:75} {violacoes:>8,}  {acao}")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS camara.silver.dq_resultados (
  ano INT COMMENT 'Ano processado',
  regra STRING COMMENT 'Regra de data quality avaliada',
  violacoes BIGINT COMMENT 'Quantidade de linhas que violaram a regra no lote',
  acao STRING COMMENT 'Ação tomada para as linhas violadas',
  executado_em TIMESTAMP COMMENT 'Momento da execução da verificação'
)
COMMENT 'Evidência das regras de data quality da Silver de despesas: uma linha por regra a cada execução.'
""")
(
    df_dq.select(F.lit(ano).alias("ano"), "regra", "violacoes", "acao", F.current_timestamp().alias("executado_em"))
    .write.mode("append").saveAsTable("camara.silver.dq_resultados")
)

if r1_violacoes:
    raise Exception(f"R1 violada: {r1_nulas} chaves nulas e {r1_repetidas} chaves repetidas no lote. MERGE cancelado.")
print("R1 OK: chave_despesa não nula e única no lote")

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
  dq_data_suspeita BOOLEAN COMMENT 'DQ R2: data de emissão futura, fora de [ano-1, ano] ou nula fora de TELEFONIA/AUXÍLIO-MORADIA',
  dq_valor_atipico BOOLEAN COMMENT 'DQ R3: valor_liquido fora da faixa esperada',
  dq_documento_invalido BOOLEAN COMMENT 'DQ R4: CNPJ/CPF preenchido sem 11 ou 14 dígitos',
  ingest_at TIMESTAMP COMMENT 'Momento da ingestão na bronze',
  source_file STRING COMMENT 'Arquivo de origem na landing',
  atualizado_em TIMESTAMP COMMENT 'Momento do último INSERT/UPDATE desta linha na silver'
)
COMMENT 'Silver da Cota Parlamentar (CEAP): 1 linha = 1 lançamento de despesa de um deputado, tipado e com flags de qualidade. Carga via MERGE idempotente por chave_despesa.'
""")
# Mantém o comentário da R2 atualizado em tabelas criadas antes do ajuste de exceções
spark.sql(f"ALTER TABLE {SILVER} ALTER COLUMN dq_data_suspeita COMMENT 'DQ R2: data de emissão futura, fora de [ano-1, ano] ou nula fora de TELEFONIA/AUXÍLIO-MORADIA'")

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
