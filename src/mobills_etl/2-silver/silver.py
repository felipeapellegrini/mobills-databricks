from pyspark import pipelines as dp
from pyspark.sql.functions import col, max
from pyspark.sql.window import Window


SOURCES = [
    {"slv": {"table_name": "cartoes", "natural_keys": ["id"], "load_strategy": "cdc"}},
    {"slv": {"table_name": "categorias", "natural_keys": ["id"], "load_strategy": "cdc"}},
    {
        "slv": {
            "table_name": "orcamentos",
            "natural_keys": ["subcategoria", "categoria", "_businessdate"],
            # cada arquivo é a planilha completa de um ano: vale o arquivo mais recente de cada ano
            "load_strategy": "partitioned_snapshot",
            "partition_by": ["_businessyear"],
            "order_by": "_sourcefiletime",
        }
    },
    {"slv": {"table_name": "contas", "natural_keys": ["id"], "load_strategy": "cdc"}},
    {
        "slv": {
            "table_name": "transacoes_pendentes",
            "natural_keys": ["id", "tipo", "_businessmonth"],
            "load_strategy": "snapshot",
        }
    },
    {
        "slv": {
            "table_name": "transacoes_efetivadas",
            "natural_keys": ["id", "tipo", "_businessmonth"],
            "load_strategy": "cdc",
        }
    },
]


def register_cdc(table_name, natural_keys):
    src_table = f"bronze.{table_name}"
    tgt_table = f"silver.{table_name}"

    dp.create_streaming_table(
        name=tgt_table, comment=f"Silver {table_name} - deduplicated by {natural_keys} SCD type 1"
    )
    dp.create_auto_cdc_flow(target=tgt_table, source=src_table, keys=natural_keys, sequence_by="_ingesttime")


def register_snapshot(table_name):
    src_table = f"bronze.{table_name}"
    tgt_table = f"silver.{table_name}"

    @dp.materialized_view(name=tgt_table, comment=f"Silver {table_name} full refresh as MV")
    def _snapshot():
        bronze = spark.read.table(src_table)
        max_snapshot = bronze.selectExpr("max(_ingesttime) as _maxdt")

        return bronze.join(max_snapshot, bronze._ingesttime == max_snapshot._maxdt).drop("_maxdt")


def register_partitioned_snapshot(table_name, natural_keys, partition_by, order_by):
    """Snapshot por partição: em cada partição fica só a carga mais recente (maior order_by).

    O alvo é SCD1 a partir de snapshot, então chaves que somem da carga mais recente são apagadas do silver.
    """
    src_table = f"bronze.{table_name}"
    tgt_table = f"silver.{table_name}"
    snapshot = f"_src_silver_{table_name}"

    @dp.materialized_view(name=snapshot, private=True)
    def _snapshot():
        latest = Window.partitionBy(*partition_by)
        return (
            spark.read.table(src_table)
            .withColumn("_maxorder", max(order_by).over(latest))
            .filter(col(order_by) == col("_maxorder"))
            .drop("_maxorder")
        )

    dp.create_streaming_table(
        name=tgt_table,
        comment=f"Silver {table_name} - latest load per {partition_by} by {order_by}, SCD type 1 on {natural_keys}",
    )
    dp.create_auto_cdc_from_snapshot_flow(target=tgt_table, source=snapshot, keys=natural_keys, stored_as_scd_type=1)


def make_silver(slv):
    table_name = slv["table_name"]
    natural_keys = slv["natural_keys"]
    load_strategy = slv["load_strategy"]

    if load_strategy == "cdc":
        register_cdc(table_name, natural_keys)
    elif load_strategy == "snapshot":
        register_snapshot(table_name)
    elif load_strategy == "partitioned_snapshot":
        register_partitioned_snapshot(table_name, natural_keys, slv["partition_by"], slv["order_by"])


silver_tables = [make_silver(**silver) for silver in SOURCES]
