from pyspark import pipelines as dp
from pyspark.sql.functions import (
    array,
    col,
    current_timestamp,
    date_format,
    explode,
    lit,
    nullif,
    regexp_replace,
    struct,
    to_date,
    trim,
    when,
)
from datetime import datetime

# Planilha de orçamentos controlada no Excel e salva como CSV (um arquivo por ano, sempre a planilha completa).
# Layout de entrada (largo): agrupador | categoria | subcategoria | 2027-01-01 | 2027-02-01 | ... (uma coluna por mês)
# Layout de saída (longo):   data | agrupador | categoria | subcategoria | planejado (+ colunas técnicas)
#
# O silver pega, para cada ano, apenas as linhas do arquivo mais recente (ver silver.py), então reenviar a
# planilha de um ano substitui a versão anterior daquele ano. Os CSVs desta pasta NÃO são apagados pelo purge.

_TABLE = "bronze.orcamentos"
_PATH = "/Volumes/mobills/default/raw_data/orcamentos"

# Excel em pt-BR salva CSV com ";" e vírgula decimal. Salve como "CSV UTF-8" para não perder os acentos.
_SEP = ";"
_ENCODING = "UTF-8"

_ID_COLS = ["agrupador", "categoria", "subcategoria"]
# cabeçalho dos meses: aceita 2027-01-01 e 01/01/2027 (Excel costuma reformatar datas ao salvar)
_MONTH_FORMATS = ["%Y-%m-%d", "%d/%m/%Y"]

_DTLOAD = datetime.now().strftime("%Y%m%d")


def _normalize(name):
    # remove o BOM do "CSV UTF-8" do Excel, espaços e maiúsculas do cabeçalho
    return name.replace("\ufeff", "").strip().lower()


def _parse_month(name):
    for fmt in _MONTH_FORMATS:
        try:
            return datetime.strptime(name, fmt).strftime("%Y-%m-01")
        except ValueError:
            continue
    return None


def _to_number(c):
    """Converte o texto do Excel em double: aceita "1.234,56", "1234,5", "R$ 1.234,56" e "1234.56"."""
    s = regexp_replace(trim(c), r"[^0-9,.\-]", "")
    s = when(s.contains(","), regexp_replace(regexp_replace(s, r"\.", ""), ",", ".")).otherwise(s)
    return nullif(s, lit("")).cast("double")


@dp.table(
    name=_TABLE,
    comment="Bronze ingestion with SDP from budget spreadsheet (Excel CSV, wide layout) via Auto Loader, unpivoted by month",
)
def bronze_orcamentos():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        # tudo como texto: o número é convertido em _to_number (vírgula decimal não é inferida)
        .option("cloudFiles.inferColumnTypes", "false")
        # planilha de um ano novo traz colunas de mês novas
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        # sobrescrever o mesmo arquivo (ex.: orcamentos_2027.csv) reprocessa a planilha
        .option("cloudFiles.allowOverwrites", "true")
        .option("header", "true")
        .option("sep", _SEP)
        .option("encoding", _ENCODING)
        .load(_PATH)
    )

    raw = raw.withColumnsRenamed({c: _normalize(c) for c in raw.columns if c != _normalize(c)})

    months = {c: _parse_month(c) for c in raw.columns}
    months = {c: m for c, m in months.items() if m}

    missing = [c for c in _ID_COLS if c not in raw.columns]
    if missing or not months:
        raise ValueError(
            f"Layout inesperado em {_PATH}: colunas ausentes {missing}, meses encontrados {list(months)}. "
            f"Colunas lidas: {raw.columns}"
        )

    # unpivot: uma linha por (agrupador, categoria, subcategoria, mês)
    long = raw.select(
        *[trim(col(c)).alias(c) for c in _ID_COLS],
        explode(
            array(*[struct(lit(m).alias("data"), raw[c].alias("valor")) for c, m in sorted(months.items())])
        ).alias("mes"),
        col("_metadata.file_path").alias("_sourcefile"),
        col("_metadata.file_modification_time").alias("_sourcefiletime"),
    )

    return (
        long.select(
            to_date(col("mes.data")).alias("data"),
            *_ID_COLS,
            _to_number(col("mes.valor")).alias("planejado"),
            "_sourcefile",
            "_sourcefiletime",
        )
        # célula vazia = sem orçamento; também descarta as colunas de outros anos (nulas neste arquivo)
        # e linhas em branco/totais sem categoria
        .filter(col("planejado").isNotNull() & nullif(col("categoria"), lit("")).isNotNull())
        .filter(nullif(col("subcategoria"), lit("")).isNotNull())
        .withColumn("_processdate", lit(_DTLOAD))
        .withColumn("_businessdate", date_format(col("data"), "yyyyMMdd"))
        .withColumn("_businessmonth", date_format(col("data"), "yyyyMM01"))
        .withColumn("_businessyear", date_format(col("data"), "yyyy"))
        .withColumn("_ingesttime", current_timestamp())
    )
