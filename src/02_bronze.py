# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: ingestão com Auto Loader
# MAGIC
# MAGIC Lê os arquivos JSON Lines do ano na landing e grava em `{catalogo}.bronze.cota_raw` **sem
# MAGIC transformações** (todas as colunas como string), acrescentando metadados de ingestão.
# MAGIC
# MAGIC | Item | Valor |
# MAGIC |---|---|
# MAGIC | Origem | `/Volumes/{catalogo}/bronze/landing/cota/ano={ano}` |
# MAGIC | Checkpoint / schema | `/Volumes/{catalogo}/bronze/checkpoints/cota/ano={ano}` |
# MAGIC | Tabela | `{catalogo}.bronze.cota_raw` |
# MAGIC | Modo | `trigger(availableNow=True)`: processa só arquivos novos (o checkpoint evita duplicar) |
# MAGIC
# MAGIC ### Parâmetro
# MAGIC - **`ano`** (padrão `2025`): todos os caminhos derivam dele.
# MAGIC - **`catalogo`** (padrão `camara_api`): catálogo do Unity Catalog.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano de referência")
dbutils.widgets.text("catalogo", "camara_api", "Catálogo")
ano = int(dbutils.widgets.get("ano"))
CATALOGO = dbutils.widgets.get("catalogo")

ORIGEM = f"/Volumes/{CATALOGO}/bronze/landing/cota/ano={ano}"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/cota/ano={ano}"
TABELA = f"{CATALOGO}.bronze.cota_raw"

print(f"Ano: {ano}\nOrigem: {ORIGEM}\nCheckpoint: {CHECKPOINT}\nTabela: {TABELA}")

# COMMAND ----------

from pyspark.sql import functions as F

fluxo = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", CHECKPOINT)
    .option("cloudFiles.inferColumnTypes", "false")
    .load(ORIGEM)
    .withColumn("ingest_at", F.current_timestamp())
    .withColumn("source_file", F.col("_metadata.file_path"))
)

consulta = (
    fluxo.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TABELA)
)
consulta.awaitTermination()

# COMMAND ----------

spark.sql(f"""
COMMENT ON TABLE {TABELA} IS
'Bronze da Cota Parlamentar (CEAP) da Câmara dos Deputados: despesas cruas da API REST de Dados Abertos, todas as colunas como string, ingeridas via Auto Loader a partir da landing. Colunas técnicas: ingest_at, source_file, _rescued_data.'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência: Landing = Bronze (para o ano)

# COMMAND ----------

total_landing = spark.read.json(ORIGEM).count()
total_bronze = spark.table(TABELA).where(F.col("source_file").contains(f"/ano={ano}/")).count()
print(f"Landing: {total_landing:,}\nBronze:  {total_bronze:,}")
assert total_landing == total_bronze, f"Divergência: landing={total_landing} bronze={total_bronze}"
print("OK: Landing = Bronze")
