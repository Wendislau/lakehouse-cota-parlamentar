# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração da API REST → Landing
# MAGIC
# MAGIC Pagina a **API REST de Dados Abertos da Câmara dos Deputados** e grava as despesas da
# MAGIC **Cota para o Exercício da Atividade Parlamentar (CEAP)**, **intactas**, no Volume de
# MAGIC landing, particionadas por mês em **JSON Lines** (um registro por linha).
# MAGIC
# MAGIC | Item | Valor |
# MAGIC |---|---|
# MAGIC | API | `https://dadosabertos.camara.leg.br/api/v2` (pública, sem chave) |
# MAGIC | Deputados | `GET /deputados?idLegislatura={leg}&itens=100`, seguindo o link `next` |
# MAGIC | Despesas | `GET /deputados/{id}/despesas?ano={ano}[&mes=..]&itens=100`, seguindo `next` até o fim |
# MAGIC | Status de cada deputado | `GET /deputados/{id}` (nome, partido e UF do último status), só de quem tem despesa |
# MAGIC | Limite | 100 itens por página (pedir mais devolve 100); total no cabeçalho `X-Total-Count` |
# MAGIC | Destino | `/Volumes/{catalogo}/bronze/landing/cota/ano={ano}/mes={MM}/cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json` |
# MAGIC | Idempotência | grava um novo arquivo **só quando o conteúdo do mês muda** (sha256); nunca sobrescreve |
# MAGIC | Conferência | por deputado, `X-Total-Count` = itens recebidos; Σ = registros gravados na landing |
# MAGIC
# MAGIC ### Parâmetros
# MAGIC - **`ano`** (padrão `2025`): ano das despesas.
# MAGIC - **`catalogo`** (padrão `camara_api`): catálogo do Unity Catalog.
# MAGIC - **`modo`** (padrão `incremental`): `incremental` consulta só os meses recentes (mês corrente e
# MAGIC   anterior; num ano já fechado, novembro e dezembro) e reaproveita o status dos deputados do último
# MAGIC   `completo`. `completo` varre os 12 meses e atualiza o status de todos (reprocessamento).

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano de referência")
dbutils.widgets.text("catalogo", "camara_api", "Catálogo")
dbutils.widgets.dropdown("modo", "incremental", ["incremental", "completo"], "Modo da extração")
ano = int(dbutils.widgets.get("ano"))
CATALOGO = dbutils.widgets.get("catalogo")
MODO = dbutils.widgets.get("modo")

import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

# A lógica pura (paginação, legislaturas, meses do modo, ordenação e hash da landing) fica em
# src/cota_lib.py, coberta pelos testes de tests/. O notebook roda na própria pasta src/.
sys.path.insert(0, os.path.abspath("."))
from cota_lib import (  # noqa: E402
    conteudo_mes,
    ids_para_status,
    legislaturas,
    meses_consulta,
    sha256_hex,
    url_despesas,
)
from cota_lib import paginar as paginar_api  # noqa: E402

inicio_extract = time.time()
API = "https://dadosabertos.camara.leg.br/api/v2"
HOJE = datetime.now(ZoneInfo("America/Sao_Paulo")).date()
MESES = meses_consulta(MODO, ano, HOJE)
# Legislaturas que cobrem o ano: cada uma dura 4 anos e começa em fevereiro (a 57ª em 2023).
# No ano de troca (2023, 2027, ...), janeiro ainda pertence à legislatura anterior.
LEGISLATURAS = legislaturas(ano)
DESTINO_ANO = f"/Volumes/{CATALOGO}/bronze/landing/cota/ano={ano}"
# Cache do status dos deputados, fora da pasta lida pelo Auto Loader (landing/cota/...)
CACHE_STATUS = f"/Volumes/{CATALOGO}/bronze/landing/cache/status_deputados_ano={ano}.json"
print(f"Ano: {ano} · legislatura(s): {LEGISLATURAS} · modo: {MODO} · meses consultados: {MESES}")
print(f"Catálogo: {CATALOGO}\nDestino: {DESTINO_ANO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estrutura no Unity Catalog
# MAGIC Garante catálogo, schemas da arquitetura medalhão e volumes de landing e checkpoints.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing COMMENT 'Despesas cruas da API da Câmara (JSON Lines por mês)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints COMMENT 'Checkpoints e schemas do Auto Loader'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cliente da API
# MAGIC `requests` com User-Agent genérico, timeout e nova tentativa com espera crescente para 429, 5xx
# MAGIC e respostas interrompidas. `paginar` segue o link `next` e devolve também o `X-Total-Count`.

# COMMAND ----------

import json
import threading
from concurrent.futures import ThreadPoolExecutor

import requests

sessao = requests.Session()
sessao.headers.update({"User-Agent": "lakehouse-cota-parlamentar/1.0 (projeto academico)",
                       "Accept": "application/json"})
estatisticas = {"requisicoes": 0, "novas_tentativas": 0}
trava = threading.Lock()  # o contador é compartilhado pelas 8 threads


def get_json(url: str, tentativas: int = 5, espera: int = 2):
    for tentativa in range(1, tentativas + 1):
        try:
            with trava:
                estatisticas["requisicoes"] += 1
            resposta = sessao.get(url, timeout=60)
            if resposta.status_code == 429 or resposta.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resposta.status_code}", response=resposta)
            resposta.raise_for_status()
            return resposta.json(), resposta.headers
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError,
                requests.exceptions.ChunkedEncodingError, ValueError) as erro:
            status = getattr(getattr(erro, "response", None), "status_code", None)
            recuperavel = status is None or status == 429 or status >= 500
            if not recuperavel or tentativa == tentativas:
                raise
            with trava:
                estatisticas["novas_tentativas"] += 1
            time.sleep(espera * tentativa)


def paginar(url: str):
    """Segue o link `next` até o fim. Devolve (itens, páginas, X-Total-Count da 1ª página)."""
    return paginar_api(url, get_json)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Deputados da legislatura (paginado)
# MAGIC Inclui quem saiu durante o mandato (suplentes, licenciados, cassados), porque todos podem ter
# MAGIC despesas no ano.

# COMMAND ----------

lista_deputados, paginas_deputados = [], 0
for leg in LEGISLATURAS:
    itens, paginas, total = paginar(f"{API}/deputados?idLegislatura={leg}&itens=100")
    assert len(itens) == total, f"/deputados legislatura {leg}: {len(itens)} itens, X-Total-Count {total}"
    lista_deputados += itens
    paginas_deputados += paginas
ids = sorted({d["id"] for d in lista_deputados})
print(f"/deputados: {len(lista_deputados)} registros em {paginas_deputados} páginas → {len(ids)} deputados distintos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Despesas de cada deputado nos meses do modo (paginado, 8 em paralelo)
# MAGIC No `incremental`, uma só consulta paginada por deputado com os meses recentes (`&mes=11&mes=12`):
# MAGIC o `X-Total-Count` vale para os meses pedidos e é conferido deputado a deputado, como no `completo`.

# COMMAND ----------


def despesas(id_deputado: int):
    itens, paginas, total = paginar(url_despesas(API, id_deputado, ano, MESES))
    return id_deputado, itens, paginas, total


inicio = time.time()
itens_api, paginas_despesas, soma_x_total, divergentes = [], 0, 0, []
with ThreadPoolExecutor(max_workers=8) as executor:
    for id_deputado, itens, paginas, total in executor.map(despesas, ids):
        paginas_despesas += paginas
        soma_x_total += total
        if len(itens) != total:
            divergentes.append((id_deputado, len(itens), total))
        itens_api += [(id_deputado, item) for item in itens]

com_despesa = sorted({id_deputado for id_deputado, _ in itens_api})
print(f"Despesas: {len(itens_api):,} itens em {paginas_despesas:,} páginas · {len(com_despesa)} deputados com despesa "
      f"· {time.time() - inicio:.0f}s")
assert not divergentes, f"Itens recebidos ≠ X-Total-Count: {divergentes[:10]}"
assert len(itens_api) == soma_x_total
fora = {int(item["mes"]) for _, item in itens_api} - set(MESES)
assert not fora, f"A API devolveu meses fora da consulta: {sorted(fora)}"
print(f"OK: X-Total-Count = itens recebidos em cada um dos {len(ids)} deputados · Σ {soma_x_total:,}")
total_fonte = len(itens_api)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Partido e UF de cada deputado (último status)
# MAGIC A despesa não traz o partido: ele vem de `/deputados/{id}`, consultado **só para quem tem despesa**.
# MAGIC O `completo` consulta todos e grava um cache no volume (fora da pasta lida pelo Auto Loader). O
# MAGIC `incremental` reaproveita esse cache e consulta só quem não está nele (ex.: suplente que acabou de
# MAGIC assumir); assim os meses recentes ficam com o mesmo partido e UF dos meses antigos, e uma troca de
# MAGIC partido entra no próximo `completo`, em todos os meses de uma vez.

# COMMAND ----------


def status(id_deputado: int) -> dict:
    corpo, _ = get_json(f"{API}/deputados/{id_deputado}")
    ultimo = corpo["dados"].get("ultimoStatus") or {}
    return {"idDeputado": id_deputado, "nomeParlamentar": ultimo.get("nome"),
            "siglaPartido": ultimo.get("siglaPartido"), "siglaUf": ultimo.get("siglaUf")}


cache = {}
if MODO == "incremental" and os.path.exists(CACHE_STATUS):
    with open(CACHE_STATUS, encoding="utf-8") as f:
        cache = {int(k): v for k, v in json.load(f).items()}
a_consultar = ids_para_status(MODO, com_despesa, cache)
with ThreadPoolExecutor(max_workers=8) as executor:
    novos = {d["idDeputado"]: d for d in executor.map(status, a_consultar)}
deputados = {**cache, **novos}
print(f"Status: {len(a_consultar)} consultados na API · {len(com_despesa) - len(a_consultar)} reaproveitados do cache")

if novos:
    os.makedirs(os.path.dirname(CACHE_STATUS), exist_ok=True)
    with open(CACHE_STATUS, "w", encoding="utf-8") as f:
        json.dump({str(k): v for k, v in sorted(deputados.items())}, f, ensure_ascii=False, indent=0)

# Cada item da API vira um registro da landing, sem alteração, acrescido de idDeputado,
# nomeParlamentar, siglaPartido e siglaUf do deputado.
registros = [{**deputados[id_deputado], **item} for id_deputado, item in itens_api]
print(f"Requisições à API: {estatisticas['requisicoes']:,} · novas tentativas: {estatisticas['novas_tentativas']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gravação por mês: landing versionada por conteúdo
# MAGIC
# MAGIC Só os **meses consultados** são avaliados; as pastas dos demais meses ficam intactas.
# MAGIC Os registros de cada mês são **ordenados** (deputado, documento, parcela, valor, data) para que o
# MAGIC mesmo conteúdo gere sempre o mesmo arquivo, independentemente da ordem das threads. O conteúdo
# MAGIC do mês recebe um **sha256**:
# MAGIC - se algum arquivo da pasta do mês tiver o mesmo hash, **nada é gravado** ("sem mudança");
# MAGIC - caso contrário, grava-se um **novo** arquivo `cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json`,
# MAGIC   sem sobrescrever os anteriores.
# MAGIC
# MAGIC **Por quê:** o Auto Loader, com o padrão `cloudFiles.allowOverwrites = false`, ignora um arquivo
# MAGIC sobrescrito no mesmo caminho. Se a Câmara corrigir um mês (glosas chegam depois), a mudança
# MAGIC chega à Bronze num arquivo novo. A Silver deduplica pela chave, mantendo o maior `ingest_at`,
# MAGIC e o `MERGE` atualiza só o que mudou. Quando o conteúdo é igual, nada muda em nenhuma camada.

# COMMAND ----------

import hashlib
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
    conteudo = conteudo_mes(linhas)
    hash_atual = sha256_hex(conteudo)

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
# MAGIC ## Conferência: API = Landing (arquivo vigente de cada mês)
# MAGIC Lê de volta, com Spark, o arquivo cujo hash corresponde ao conteúdo atual da API em cada mês.

# COMMAND ----------

caminhos_vigentes = [caminho for caminho, _ in vigentes.values()]
total_landing = spark.read.json(caminhos_vigentes).count() if caminhos_vigentes else 0
print(f"API (Σ X-Total-Count): {total_fonte:,}\nLanding:               {total_landing:,} "
      f"(arquivos vigentes de {len(caminhos_vigentes)} meses)")
assert total_fonte == total_landing, f"Divergência: api={total_fonte} landing={total_landing}"
print("OK: API = Landing")
dbutils.jobs.taskValues.set(key="total_fonte", value=total_fonte)

duracao = time.time() - inicio_extract
print(f"\nModo {MODO} · meses {MESES} · {estatisticas['requisicoes']:,} requisições à API · {duracao:.0f}s no extract")
dbutils.jobs.taskValues.set(key="modo", value=MODO)
dbutils.jobs.taskValues.set(key="requisicoes", value=estatisticas["requisicoes"])
