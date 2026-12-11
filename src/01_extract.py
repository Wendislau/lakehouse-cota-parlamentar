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
# MAGIC | Destino | `/Volumes/camara/bronze/landing/cota/ano={ano}/mes={MM}/cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json` |
# MAGIC | Idempotência | grava um novo arquivo **só quando o conteúdo do mês muda** (sha256); nunca sobrescreve |
# MAGIC | Conferência | registros na fonte == registros do arquivo vigente de cada mês |
# MAGIC | Conferência via API | amostra de 10 deputados na API REST paginada × Landing → `camara.bronze.conferencia_api` |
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
# MAGIC ## Gravação por mês: landing versionada por conteúdo
# MAGIC
# MAGIC Cada registro é serializado sem alteração, em JSON Lines, e o conteúdo do mês recebe um
# MAGIC **sha256**:
# MAGIC - se algum arquivo já existente na pasta do mês tiver o mesmo hash (inclusive o legado
# MAGIC   `cota_{ano}_{MM}.json`), **nada é gravado** ("sem mudança");
# MAGIC - caso contrário, grava-se um **novo** arquivo `cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json`,
# MAGIC   sem sobrescrever os anteriores.
# MAGIC
# MAGIC **Por quê:** o Auto Loader, com o padrão `cloudFiles.allowOverwrites = false`, ignora um arquivo
# MAGIC sobrescrito no mesmo caminho. Se a Câmara republicasse um mês (glosas e restituições chegam
# MAGIC depois), a mudança nunca chegaria à Bronze. Com um arquivo novo, ela chega. A Silver
# MAGIC deduplica pela chave, mantendo o maior `ingest_at`, e o `MERGE` atualiza só o que mudou.
# MAGIC Quando o conteúdo é igual, nada muda em nenhuma camada.

# COMMAND ----------

import hashlib
import os
from collections import defaultdict
from datetime import datetime, timezone


def sha256_arquivo(caminho: str) -> str:
    h = hashlib.sha256()
    with open(caminho, "rb") as f:
        for bloco in iter(lambda: f.read(1 << 20), b""):
            h.update(bloco)
    return h.hexdigest()


por_mes = defaultdict(list)
for registro in registros:
    por_mes[int(registro["mes"])].append(registro)

carimbo = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
vigentes = {}       # mes -> (caminho do arquivo vigente, qtd de registros)
arquivos_novos = 0

for mes, linhas in sorted(por_mes.items()):
    pasta = f"{DESTINO_ANO}/mes={mes:02d}"
    os.makedirs(pasta, exist_ok=True)
    conteudo = "".join(json.dumps(linha, ensure_ascii=False) + "\n" for linha in linhas).encode("utf-8")
    hash_atual = hashlib.sha256(conteudo).hexdigest()

    existente = next(
        (f"{pasta}/{nome}" for nome in sorted(os.listdir(pasta))
         if nome.endswith(".json") and sha256_arquivo(f"{pasta}/{nome}") == hash_atual),
        None,
    )
    if existente:
        vigentes[mes] = (existente, len(linhas))
        situacao = f"sem mudança     → {os.path.basename(existente)}"
    else:
        caminho = f"{pasta}/cota_{ano}_{mes:02d}_{carimbo}_{hash_atual[:8]}.json"
        with open(caminho, "wb") as arquivo:
            arquivo.write(conteudo)
        vigentes[mes] = (caminho, len(linhas))
        arquivos_novos += 1
        situacao = f"gravado novo    → {os.path.basename(caminho)}"
    print(f"mes={mes:02d}: {len(linhas):>7,} registros · {situacao}")

print(f"\nArquivos novos nesta execução: {arquivos_novos}")
dbutils.jobs.taskValues.set(key="arquivos_novos", value=arquivos_novos)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência: Fonte = Landing (arquivo vigente de cada mês)
# MAGIC Lê de volta, com Spark, o arquivo cujo hash corresponde ao conteúdo atual da fonte em cada mês.

# COMMAND ----------

caminhos_vigentes = [caminho for caminho, _ in vigentes.values()]
total_landing = spark.read.json(caminhos_vigentes).count()
print(f"Fonte:   {total_fonte:,}\nLanding: {total_landing:,} (arquivos vigentes de {len(caminhos_vigentes)} meses)")
assert total_fonte == total_landing, f"Divergência: fonte={total_fonte} landing={total_landing}"
print("OK: Fonte = Landing")
dbutils.jobs.taskValues.set(key="total_fonte", value=total_fonte)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência: Landing × API REST paginada (amostra de deputados)
# MAGIC
# MAGIC O arquivo anual é a fonte da carga (1 requisição de ~9 MB). A API REST do mesmo portal,
# MAGIC `https://dadosabertos.camara.leg.br/api/v2`, serve para **conferir** a Landing:
# MAGIC
# MAGIC 1. `GET /deputados?itens=100`, seguindo o link `next` até o fim: lista os deputados em exercício.
# MAGIC 2. Amostra determinística: os **10 primeiros por id** da API que aparecem na Landing (casados por
# MAGIC    nome parlamentar + UF, porque o arquivo não traz o id da API).
# MAGIC 3. Para cada um, `GET /deputados/{id}/despesas?ano={ano}&itens=100`, seguindo `next`. A API devolve
# MAGIC    no máximo 100 itens por página, mesmo pedindo mais; o total vem no cabeçalho `X-Total-Count`.
# MAGIC 4. Casa os documentos por (`codDocumento` = `idDocumento`, `parcela`) e compara quantidades e
# MAGIC    `valorDocumento`.
# MAGIC
# MAGIC **Diferenças conhecidas, investigadas antes de escrever o assert:**
# MAGIC - A API traz **passagens do SIGEPA com `codDocumento` em formato GUID** que não estão no arquivo
# MAGIC   anual. São contadas à parte (`so_api_guid`) e não reprovam a conferência.
# MAGIC - O **sinal do `valorLiquido` vem invertido na API** em boa parte dos documentos (ex.: valorDocumento
# MAGIC   190, valorLiquido -190). Por isso a comparação de valor usa `valorDocumento`, e os casos de sinal
# MAGIC   invertido são só contados (`liquido_sinal_invertido`).
# MAGIC
# MAGIC O assert falha se algum documento da Landing não existir na API, se a API tiver documento numérico
# MAGIC que o arquivo não tem, ou se a soma do `valorDocumento` dos casados divergir em mais de R$ 0,05
# MAGIC por documento (o arquivo arredonda algumas casas). O resultado vai para `camara.bronze.conferencia_api`.

# COMMAND ----------

import unicodedata
from collections import Counter

API = "https://dadosabertos.camara.leg.br/api/v2"
AMOSTRA = 10


def get_json(url: str, tentativas: int = 4, espera: int = 3):
    cabecalhos = {"User-Agent": "lakehouse-cota-parlamentar/1.0 (projeto academico)", "Accept": "application/json"}
    for tentativa in range(1, tentativas + 1):
        try:
            resposta = requests.get(url, headers=cabecalhos, timeout=60)
            if resposta.status_code == 429 or resposta.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resposta.status_code}", response=resposta)
            resposta.raise_for_status()
            return resposta.json(), resposta.headers
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as erro:
            status = getattr(getattr(erro, "response", None), "status_code", None)
            if (status is not None and status != 429 and status < 500) or tentativa == tentativas:
                raise
            time.sleep(espera * tentativa)


def paginar(url: str):
    """Segue o link `next` até o fim. Devolve (itens, páginas, X-Total-Count da 1ª página)."""
    itens, paginas, total = [], 0, None
    while url:
        corpo, cabecalhos = get_json(url)
        paginas += 1
        if total is None:
            total = int(cabecalhos.get("X-Total-Count", -1))
        itens += corpo["dados"]
        url = next((link["href"] for link in corpo["links"] if link["rel"] == "next"), None)
    return itens, paginas, total


def norm(texto) -> str:
    return unicodedata.normalize("NFKD", texto or "").encode("ascii", "ignore").decode().upper().strip()


inicio = time.time()
deputados, paginas_dep, _ = paginar(f"{API}/deputados?itens=100&ordem=ASC&ordenarPor=id")
print(f"/deputados: {len(deputados)} deputados em {paginas_dep} páginas")

landing_por_dep = defaultdict(list)
for registro in registros:
    landing_por_dep[(norm(registro["nomeParlamentar"]), registro["siglaUF"])].append(registro)

amostra = [d for d in sorted(deputados, key=lambda d: d["id"])
           if (norm(d["nome"]), d["siglaUf"]) in landing_por_dep][:AMOSTRA]

linhas_conf = []
for dep in amostra:
    api, paginas, total_header = paginar(f"{API}/deputados/{dep['id']}/despesas?ano={ano}&itens=100")
    land = landing_por_dep[(norm(dep["nome"]), dep["siglaUf"])]

    chave_api = lambda a: (str(a["codDocumento"]), int(a["parcela"] or 0))
    chave_land = lambda r: (str(r.get("idDocumento")), int(r.get("parcela") or 0))
    grupos_api, grupos_land = defaultdict(list), defaultdict(list)
    for a in api:
        grupos_api[chave_api(a)].append(a)
    for r in land:
        grupos_land[chave_land(r)].append(r)

    so_api_guid = sum(len(v) for k, v in grupos_api.items() if k not in grupos_land and not k[0].isdigit())
    so_api_outros = sum(max(len(v) - len(grupos_land.get(k, [])), 0) for k, v in grupos_api.items() if k[0].isdigit())
    so_landing = sum(max(len(v) - len(grupos_api.get(k, [])), 0) for k, v in grupos_land.items())
    casados, soma_api, soma_land, invertidos = 0, 0.0, 0.0, 0
    for k, lista_land in grupos_land.items():
        lista_api = grupos_api.get(k, [])
        if len(lista_api) != len(lista_land):
            continue
        casados += len(lista_land)
        soma_api += sum(a["valorDocumento"] for a in lista_api)
        soma_land += sum(float(r["valorDocumento"]) for r in lista_land)
        for a, r in zip(sorted(lista_api, key=lambda a: a["valorDocumento"]),
                        sorted(lista_land, key=lambda r: float(r["valorDocumento"]))):
            vl = float(r["valorLiquido"])
            if vl != 0 and abs(vl + a["valorLiquido"]) < 0.01:
                invertidos += 1
    ok = (so_landing == 0 and so_api_outros == 0 and total_header == len(api)
          and abs(soma_api - soma_land) <= 0.05 * max(casados, 1))
    linhas_conf.append((ano, dep["id"], dep["nome"], dep["siglaUf"], paginas, total_header, len(api), len(land),
                        casados, so_api_guid, so_api_outros, so_landing, round(soma_api, 2), round(soma_land, 2),
                        invertidos, ok))

colunas = ["ano", "id_deputado_api", "nome", "uf", "paginas", "x_total_count", "qtd_api", "qtd_landing",
           "casados", "so_api_guid", "so_api_outros", "so_landing", "soma_doc_api_casados",
           "soma_doc_landing_casados", "liquido_sinal_invertido", "ok"]
from pyspark.sql import functions as F

df_conf = spark.createDataFrame(linhas_conf, colunas).withColumn("checked_at", F.current_timestamp())
(df_conf.write.mode("append").option("mergeSchema", "true")
 .saveAsTable(f"{CATALOGO}.bronze.conferencia_api"))
spark.sql(f"COMMENT ON TABLE {CATALOGO}.bronze.conferencia_api IS "
          "'Conferência da Landing (arquivo anual) contra a API REST paginada, numa amostra de deputados. Uma linha por deputado e execução.'")
df_conf.drop("checked_at").show(truncate=False)
print(f"Tempo da conferência via API: {time.time() - inicio:.1f}s")

reprovados = [l for l in linhas_conf if not l[-1]]
assert not reprovados, f"Landing diverge da API sem explicação: {reprovados}"
print(f"OK: {len(linhas_conf)} deputados conferidos; diferenças só nas categorias explicadas "
      f"(SIGEPA com id GUID: {sum(l[9] for l in linhas_conf)}; valorLiquido com sinal invertido na API: "
      f"{sum(l[14] for l in linhas_conf)})")
