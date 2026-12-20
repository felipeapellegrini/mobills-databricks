from pyspark import pipelines as dp
from pyspark.sql.functions import coalesce, col, current_date, greatest, lit, round, sum, trunc, when

_SILVER = "silver.orcamentos"
_TRANSACOES = "gold.transacoes"
_GOLD = "gold.orcamentos"
_SNAPSHOT = "_src_gold_orcamentos"

_KEYS = ["subcategoria", "categoria", "data_orcamento"]


@dp.materialized_view(name=_SNAPSHOT, private=True)
def _source():
    """Orçamento planejado (planilha) x consumido (transações) por subcategoria e mês.

    - consumido: despesas efetivadas + pendentes do mês na subcategoria; despesas vêm negativas, então inverte
      o sinal (sem abs) para que estornos abatam do consumido.
    - saldo: planejado - consumido, nunca negativo, e 0 em mês já fechado (não haverá mais gastos).
    """
    consumo = (
        spark.read.table(_TRANSACOES)
        .filter(col("natureza") == "Despesas")
        .groupBy(col("ano_mes").alias("data_orcamento"), "categoria", "subcategoria")
        .agg((-sum("valor")).alias("consumido"))
    )

    orcamentos = spark.read.table(_SILVER).select(
        col("data").alias("data_orcamento"),
        "agrupador",
        "categoria",
        "subcategoria",
        "planejado",
    )

    return (
        orcamentos.join(consumo, ["data_orcamento", "categoria", "subcategoria"], "left")
        .withColumn("consumido", round(coalesce(col("consumido"), lit(0.0)), 2))
        .withColumn(
            "saldo",
            when(
                col("data_orcamento") >= trunc(current_date(), "MM"),
                greatest(round(col("planejado") - col("consumido"), 2), lit(0.0)),
            ).otherwise(lit(0.0)),
        )
        .select(*_KEYS[::-1], "agrupador", "planejado", "consumido", "saldo")
    )


dp.create_streaming_table(name=_GOLD)

dp.create_auto_cdc_from_snapshot_flow(target=_GOLD, source=_SNAPSHOT, keys=_KEYS, stored_as_scd_type=1)
