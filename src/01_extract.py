# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração → Landing
# MAGIC
# MAGIC Baixa o arquivo anual oficial da **Cota para o Exercício da Atividade Parlamentar (CEAP)**
# MAGIC publicado pela Câmara dos Deputados e grava o conteúdo, **intacto**, no Volume de landing,
# MAGIC particionado por mês em **JSON Lines** (um registro por linha).
# MAGIC
# MAGIC | Item | Valor |
# MAGIC |---|---|
# MAGIC | Fonte | `https://www.camara.leg.br/cotas/Ano-{ano}.json.zip` |
# MAGIC | Destino | `/Volumes/camara/bronze/landing/cota/ano={ano}/mes={MM}/cota_{ano}_{MM}.json` |
# MAGIC | Idempotência | cada execução sobrescreve o arquivo do mês |
# MAGIC | Conferência | registros na fonte == registros lidos da landing |
# MAGIC
# MAGIC ### Parâmetro
# MAGIC - **`ano`** (padrão `2025`): ano de referência do arquivo da Câmara.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano de referência")
ano = int(dbutils.widgets.get("ano"))

CATALOGO = "camara"
URL_FONTE = f"https://www.camara.leg.br/cotas/Ano-{ano}.json.zip"
DESTINO_ANO = f"/Volumes/{CATALOGO}/bronze/landing/cota/ano={ano}"

print(f"Ano: {ano}\nFonte: {URL_FONTE}\nDestino: {DESTINO_ANO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estrutura no Unity Catalog
# MAGIC Garante catálogo, schemas da arquitetura medalhão e volumes de landing e checkpoints.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing COMMENT 'Arquivos brutos da Câmara (JSON Lines por mês)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints COMMENT 'Checkpoints e schemas do Auto Loader'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download
# MAGIC `requests` com User-Agent genérico, timeout e nova tentativa simples para respostas 429 e 5xx.

# COMMAND ----------

import io
import json
import time
import zipfile

import requests


def baixar(url: str, tentativas: int = 4, espera: int = 5) -> bytes:
    cabecalhos = {"User-Agent": "lakehouse-cota-parlamentar/1.0 (projeto academico)"}
    for tentativa in range(1, tentativas + 1):
        try:
            resposta = requests.get(url, headers=cabecalhos, timeout=300)
            if resposta.status_code == 429 or resposta.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resposta.status_code}", response=resposta)
            resposta.raise_for_status()
            return resposta.content
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as erro:
            status = getattr(getattr(erro, "response", None), "status_code", None)
            recuperavel = status is None or status == 429 or status >= 500
            if not recuperavel or tentativa == tentativas:
                raise
            print(f"Tentativa {tentativa} falhou ({erro}); nova tentativa em {espera * tentativa}s")
            time.sleep(espera * tentativa)


conteudo_zip = baixar(URL_FONTE)
with zipfile.ZipFile(io.BytesIO(conteudo_zip)) as zf:
    nome_json = f"Ano-{ano}.json"
    registros = json.loads(zf.read(nome_json))["dados"]

total_fonte = len(registros)
print(f"Zip: {len(conteudo_zip) / 1e6:.1f} MB · registros na fonte: {total_fonte:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravação por mês (JSON Lines)
# MAGIC Cada registro é serializado sem alteração. O arquivo do mês é sobrescrito, então reexecutar
# MAGIC o notebook produz o mesmo resultado.

# COMMAND ----------

import os
from collections import defaultdict

por_mes = defaultdict(list)
for registro in registros:
    por_mes[int(registro["mes"])].append(registro)

for mes, linhas in sorted(por_mes.items()):
    pasta = f"{DESTINO_ANO}/mes={mes:02d}"
    os.makedirs(pasta, exist_ok=True)
    caminho = f"{pasta}/cota_{ano}_{mes:02d}.json"
    with open(caminho, "w", encoding="utf-8") as arquivo:
        for linha in linhas:
            arquivo.write(json.dumps(linha, ensure_ascii=False) + "\n")
    print(f"mes={mes:02d}: {len(linhas):>7,} registros → {caminho}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência: Fonte = Landing

# COMMAND ----------

total_landing = spark.read.json(DESTINO_ANO).count()
print(f"Fonte:   {total_fonte:,}\nLanding: {total_landing:,}")
assert total_fonte == total_landing, f"Divergência: fonte={total_fonte} landing={total_landing}"
print("OK: Fonte = Landing")
dbutils.jobs.taskValues.set(key="total_fonte", value=total_fonte)
