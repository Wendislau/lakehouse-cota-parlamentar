# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: contrato da tabela e MERGE idempotente
# MAGIC
# MAGIC Transforma os registros crus de `{catalogo}.bronze.cota_raw` (API REST da Câmara) em
# MAGIC `{catalogo}.silver.despesas`: tipos corretos, nomes em snake_case, sinal do valor líquido
# MAGIC normalizado, chave técnica e carga incremental via `MERGE`.
# MAGIC
# MAGIC ### Grão
# MAGIC **1 linha = 1 lançamento de despesa**: um documento (ou parcela de documento) de um deputado,
# MAGIC como publicado pela API. Estornos (valor negativo) são lançamentos próprios.
# MAGIC
# MAGIC ### Escopo
# MAGIC Entram **todos os tipos de despesa** do ano (sem filtro por subcota). Inclusive TELEFONIA
# MAGIC com `codDocumento = 0`, que são lançamentos legítimos da fonte. As **lideranças partidárias**
# MAGIC não são deputados e não aparecem na rota `/deputados/{id}/despesas`, então ficam fora.
# MAGIC
# MAGIC ### Parâmetros
# MAGIC - **`ano`** (padrão `2025`): processa apenas os arquivos da landing desse ano.
# MAGIC - **`catalogo`** (padrão `camara_api`): catálogo do Unity Catalog.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano de referência")
dbutils.widgets.text("catalogo", "camara_api", "Catálogo")
ano = int(dbutils.widgets.get("ano"))
CATALOGO = dbutils.widgets.get("catalogo")

BRONZE = f"{CATALOGO}.bronze.cota_raw"
SILVER = f"{CATALOGO}.silver.despesas"
DQ = f"{CATALOGO}.silver.dq_resultados"
print(f"Ano: {ano}\nOrigem: {BRONZE}\nDestino: {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sinal do valor líquido
# MAGIC
# MAGIC Na API, o `valorLiquido` vem **com sinal trocado nos reembolsos**: um documento de R$ 190,00
# MAGIC sem glosa aparece com líquido -190,00. Em 2025 (235.725 itens):
# MAGIC
# MAGIC | Relação na API | Itens | Tipos de despesa |
# MAGIC |---|---:|---|
# MAGIC | `valorLiquido = -(valorDocumento - valorGlosa)` | 169.431 | todos os reembolsos (combustível, divulgação, escritório, telefonia, ...) |
# MAGIC | `valorLiquido = valorDocumento - valorGlosa` | 66.074 | passagens SIGEPA e RPA, missão oficial e auxílio-moradia |
# MAGIC | outro (reembolso parcial) | 220 | reembolsos com líquido menor que o documento |
# MAGIC
# MAGIC A separação é exata por tipo de despesa. O arquivo anual da Câmara, que publica os mesmos
# MAGIC documentos, traz o líquido **positivo** nos reembolsos (conferido em 4.084 documentos de 10
# MAGIC deputados). Por isso a Silver guarda o valor da API em `valor_liquido_api` e calcula
# MAGIC `valor_liquido` invertendo o sinal fora dos tipos `TIPOS_SINAL_DIRETO`.
# MAGIC
# MAGIC ## Decisão da chave (`chave_despesa`)
# MAGIC
# MAGIC Testes de unicidade nos 235.725 itens de 2025: grupos repetidos por chave candidata.
# MAGIC
# MAGIC | Chave candidata | Grupos repetidos |
# MAGIC |---|---:|
# MAGIC | `id_deputado, codDocumento` | 13.818 |
# MAGIC | + `parcela` | 13.816 |
# MAGIC | + `numDocumento, mes, codLote` | 12.269 |
# MAGIC | + `valorDocumento` | 114 |
# MAGIC | + `valorLiquido` | 43 |
# MAGIC | + `dataDocumento, tipoDespesa, cnpjCpfFornecedor` | 43 |
# MAGIC
# MAGIC Os 43 grupos que sobram são **cópias idênticas** (todos os campos iguais): 44 itens repetidos,
# MAGIC todos de passagem aérea SIGEPA, que a API devolve duas vezes. Nenhuma combinação sem o valor é
# MAGIC única: um mesmo bilhete tem emissão (+) e estorno (-) no mesmo mês e parcela.
# MAGIC
# MAGIC **Chave adotada (11 campos):** `id_deputado, id_documento, num_documento, parcela, mes, lote,
# MAGIC valor_documento, valor_liquido_api, data_emissao, tipo_despesa, cnpj_cpf_fornecedor`, materializada
# MAGIC como `chave_despesa = sha2(...)`. As cópias idênticas caem na deduplicação.
# MAGIC
# MAGIC **Colunas de versão** (o que pode mudar num mesmo lançamento e gera `UPDATE`): `valor_glosa`,
# MAGIC `url_documento`, `sigla_partido`, `sigla_uf`, `nome_parlamentar` (além das flags de qualidade).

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


# Tipos em que a API já publica o valor líquido com o sinal certo
TIPOS_SINAL_DIRETO = ["PASSAGEM AÉREA - SIGEPA", "PASSAGEM AÉREA - RPA",
                      "PASSAGEM AÉREA - MISSÃO OFICIAL", "COMPLEMENTAÇÃO DO AUXÍLIO-MORADIA"]

bronze_ano = spark.table(BRONZE).where(F.col("source_file").contains(f"/ano={ano}/"))
total_bronze = bronze_ano.count()

tipada = bronze_ano.select(
    inteiro("idDeputado").alias("id_deputado"),
    txt("nomeParlamentar").alias("nome_parlamentar"),
    txt("siglaUf").alias("sigla_uf"),
    txt("siglaPartido").alias("sigla_partido"),
    txt("tipoDespesa").alias("tipo_despesa"),
    txt("nomeFornecedor").alias("fornecedor"),
    F.nullif(F.regexp_replace(F.col("cnpjCpfFornecedor"), "[^0-9]", ""), F.lit("")).alias("cnpj_cpf_fornecedor"),
    txt("numDocumento").alias("num_documento"),
    txt("tipoDocumento").alias("tipo_documento"),
    ts("dataDocumento").alias("data_emissao"),
    dec("valorDocumento").alias("valor_documento"),
    dec("valorGlosa").alias("valor_glosa"),
    dec("valorLiquido").alias("valor_liquido_api"),
    inteiro("mes").alias("mes"),
    inteiro("ano").alias("ano"),
    inteiro("parcela").alias("parcela"),
    txt("codLote").alias("lote"),
    txt("numRessarcimento").alias("ressarcimento"),
    txt("codDocumento").alias("id_documento"),
    txt("urlDocumento").alias("url_documento"),
    F.col("ingest_at"),
    F.col("source_file"),
).withColumn(
    "valor_liquido",
    F.when(F.col("tipo_despesa").isin(*TIPOS_SINAL_DIRETO), F.col("valor_liquido_api"))
    .otherwise(-F.col("valor_liquido_api")).cast("DECIMAL(12,2)"),
)

# Chave técnica: hash dos 11 campos já normalizados (nulo vira string vazia para não anular o hash)
campos_chave = ["id_deputado", "id_documento", "num_documento", "parcela", "mes", "lote", "valor_documento",
                "valor_liquido_api", "data_emissao", "tipo_despesa", "cnpj_cpf_fornecedor"]
tipada = tipada.withColumn(
    "chave_despesa",
    F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in campos_chave]), 256),
).withColumn("is_estorno", F.col("valor_liquido") < 0)
# COMMAND ----------

# MAGIC %md
# MAGIC ## Deduplicação do lote de origem
# MAGIC Se a mesma chave chegar mais de uma vez (cópia idêntica devolvida pela API ou reprocessamento de
# MAGIC arquivo), fica a versão com o maior `ingest_at`. Em 2025 são 44 cópias idênticas de passagens SIGEPA.

# COMMAND ----------

janela = Window.partitionBy("chave_despesa").orderBy(F.col("ingest_at").desc())
dedup = tipada.withColumn("_rn", F.row_number().over(janela)).where("_rn = 1").drop("_rn")
total_dedup = dedup.count()
descartadas = total_bronze - total_dedup

print(f"Linhas na bronze ({ano}):        {total_bronze:,}")
print(f"Linhas após deduplicar:          {total_dedup:,}")
print(f"Descartadas (chave repetida no lote, mantido o maior ingest_at): {descartadas:,}")
dbutils.jobs.taskValues.set(key="descartadas_dedup", value=descartadas)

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
# MAGIC O resultado de cada execução fica em `{catalogo}.silver.dq_resultados`.
# MAGIC
# MAGIC **Faixa da R3.** Na distribuição de `valor_liquido` de 2025, os maiores valores positivos são de
# MAGIC *Divulgação da atividade parlamentar* (máx. 140.000), subcota que concentra contratos grandes; por
# MAGIC isso o teto é 200.000. No lado negativo, os estornos costumam ser pequenos, e o piso de -50.000
# MAGIC isola os estornos muito acima do padrão.
# MAGIC
# MAGIC **Exceções da R2.** TELEFONIA e *Complementação do auxílio-moradia* não têm documento fiscal com
# MAGIC data de emissão: na API, os 8.675 itens sem `dataDocumento` são exatamente desses dois tipos
# MAGIC (7.841 + 834). Por isso podem ter data nula. As demais linhas marcadas são datas fora do ano.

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

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DQ} (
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
    .write.mode("append").saveAsTable(DQ)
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
  chave_despesa STRING NOT NULL COMMENT 'Chave técnica: sha2-256 de id_deputado, id_documento, num_documento, parcela, mes, lote, valor_documento, valor_liquido_api, data_emissao, tipo_despesa, cnpj_cpf_fornecedor',
  id_deputado INT COMMENT 'Identificador do deputado na API de Dados Abertos (/deputados/{id})',
  nome_parlamentar STRING COMMENT 'Nome parlamentar (último status na API)',
  sigla_uf STRING COMMENT 'UF do deputado (último status na API)',
  sigla_partido STRING COMMENT 'Partido do deputado (último status na API)',
  tipo_despesa STRING COMMENT 'Tipo de despesa (subcota) da CEAP',
  fornecedor STRING COMMENT 'Nome do fornecedor ou prestador do serviço',
  cnpj_cpf_fornecedor STRING COMMENT 'CNPJ (14 dígitos) ou CPF (11 dígitos) do fornecedor, somente números',
  num_documento STRING COMMENT 'Número do documento fiscal (ou bilhete)',
  tipo_documento STRING COMMENT 'Tipo do documento fiscal (Nota Fiscal, Recibos/Outros, DANFE/DACTE, ...)',
  data_emissao TIMESTAMP COMMENT 'Data do documento (dataDocumento)',
  valor_documento DECIMAL(12,2) COMMENT 'Valor bruto do documento, em R$',
  valor_glosa DECIMAL(12,2) COMMENT 'Valor glosado (não reembolsado) pela Câmara, em R$',
  valor_liquido_api DECIMAL(12,2) COMMENT 'valorLiquido como a API publica (sinal trocado nos reembolsos)',
  valor_liquido DECIMAL(12,2) COMMENT 'Valor líquido reembolsado, em R$, com o sinal normalizado; negativo indica estorno',
  mes INT COMMENT 'Mês de competência do lançamento',
  ano INT COMMENT 'Ano de competência do lançamento',
  parcela INT COMMENT 'Número da parcela (0 quando não parcelado)',
  lote STRING COMMENT 'Lote de processamento da Câmara (codLote)',
  ressarcimento STRING COMMENT 'Número do ressarcimento informado pela Câmara',
  id_documento STRING COMMENT 'Identificador do documento na Câmara (codDocumento; GUID em parte das passagens SIGEPA; 0 em TELEFONIA)',
  url_documento STRING COMMENT 'URL da imagem do documento fiscal',
  is_estorno BOOLEAN COMMENT 'Verdadeiro quando valor_liquido < 0 (estorno/crédito)',
  dq_data_suspeita BOOLEAN COMMENT 'DQ R2: data de emissão futura, fora de [ano-1, ano] ou nula fora de TELEFONIA/AUXÍLIO-MORADIA',
  dq_valor_atipico BOOLEAN COMMENT 'DQ R3: valor_liquido fora da faixa esperada',
  dq_documento_invalido BOOLEAN COMMENT 'DQ R4: CNPJ/CPF preenchido sem 11 ou 14 dígitos',
  ingest_at TIMESTAMP COMMENT 'Momento da ingestão na bronze',
  source_file STRING COMMENT 'Arquivo de origem na landing',
  atualizado_em TIMESTAMP COMMENT 'Momento do último INSERT/UPDATE desta linha na silver'
)
COMMENT 'Silver da Cota Parlamentar (CEAP), extraída da API REST de Dados Abertos: 1 linha = 1 lançamento de despesa de um deputado, tipado e com flags de qualidade. Carga via MERGE idempotente por chave_despesa.'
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
versao = ["valor_glosa", "url_documento", "sigla_partido", "sigla_uf", "nome_parlamentar",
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
