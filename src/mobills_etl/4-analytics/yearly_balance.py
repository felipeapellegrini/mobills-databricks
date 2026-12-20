from pyspark import pipelines as dp
from pyspark.sql.functions import *

_TRANSACOES = "gold.transacoes"
_CONTROL_BUDGET = "analytics.control_budget"
_ORCAMENTOS = "gold.orcamentos"
_CATEGORIAS = "gold.categorias"
_INVESTIMENTOS = "Viver o depois"

_SNAPSHOT = "_src_yeraly_balance"
_ANALYTICS = "analytics.yearly_balance"


def _saldo_investimentos(trs):
    """Saldo de orçamento de "Viver o depois" por mês e subcategoria, com as regras do control_budget:
    só a partir do mês corrente, só onde há orçamento e nunca negativo."""
    keys = ["ano_mes", "categoria", "subcategoria"]
    gastos = (
        trs.filter((col("natureza") == "Despesas") & (col("categoria") == _INVESTIMENTOS))
        .groupBy(keys)
        .agg((-sum("valor")).alias("despesas"))
    )
    agrupadores = (
        spark.read.table(_CATEGORIAS)
        .filter(col("categoria") == _INVESTIMENTOS)
        .select("categoria", "subcategoria", "agrupador")
        .distinct()
    )
    return (
        spark.read.table(_ORCAMENTOS)
        .filter((col("categoria") == _INVESTIMENTOS) & (col("data_orcamento") >= trunc(current_date(), "MM")))
        .groupBy(col("data_orcamento").alias("ano_mes"), "categoria", "subcategoria")
        .agg(sum("planejado").alias("orcamento"))
        .filter(col("orcamento") > 0)
        .join(gastos, keys, "left")
        .join(agrupadores, ["categoria", "subcategoria"], "left")
        .select(
            "ano_mes",
            coalesce(col("agrupador"), lit(_INVESTIMENTOS)).alias("agrupador"),
            "categoria",
            greatest(col("orcamento") - coalesce(col("despesas"), lit(0.0)), lit(0.0)).alias("saldo_orcamento"),
        )
    )


@dp.materialized_view(name=_SNAPSHOT, private=True)
def source():
    trs = spark.read.table(_TRANSACOES).withColumn("ano", to_date(date_format("data_transacao", "yyyy-01-01")))

    receitas = trs.filter(col("natureza") == "Receitas").groupBy("ano").agg(sum("valor").alias("total_receitas"))

    # despesas vêm negativas: inverte o sinal em vez de abs() para que categorias com saldo
    # positivo (estornos) abatam do total e a soma das categorias bata com despesas_ano
    despesas_ano = trs.filter(col("natureza") == "Despesas").groupBy("ano").agg((-sum("valor")).alias("despesas_ano"))

    # saldo de orçamento em aberto: vem do control_budget, onde já é 0 nos meses fechados
    # (só conta do mês atual em diante); o control_budget não tem "Viver o depois", então o
    # saldo dele é calculado aqui com as mesmas regras
    saldos = (
        spark.read.table(_CONTROL_BUDGET)
        .select("ano_mes", "agrupador", "categoria", "saldo_orcamento")
        .unionByName(_saldo_investimentos(trs))
        .withColumn("ano", trunc("ano_mes", "year"))
        .groupBy(["ano", "agrupador", "categoria"])
        .agg(sum("saldo_orcamento").alias("saldo_orcamento"))
        .filter(col("saldo_orcamento") > 0)
    )

    despesas = (
        trs.filter(col("natureza") == "Despesas")
        .groupBy(["ano", "agrupador", "categoria"])
        .agg((-sum("valor")).alias("despesas"))
        # full: categoria só com orçamento em aberto (sem gasto no ano) também aparece
        .join(saldos, on=["ano", "agrupador", "categoria"], how="full")
        .withColumn("despesas", coalesce(col("despesas"), lit(0.0)))
        .withColumn("saldo_orcamento", coalesce(col("saldo_orcamento"), lit(0.0)))
        # o que já foi gasto + o que ainda está orçado = despesa prevista
        .withColumn("despesas_previstas", col("despesas") + col("saldo_orcamento"))
        .join(despesas_ano, on="ano", how="left")
    )

    final_ds = (
        despesas.join(receitas, on="ano", how="outer")
        .withColumn("prc_despesas", round(col("despesas") / col("despesas_ano"), 2))
        .withColumn("prc_receitas", round(col("despesas") / col("total_receitas"), 2))
    )

    return final_ds


dp.create_streaming_table(name=_ANALYTICS)
dp.create_auto_cdc_from_snapshot_flow(
    source=_SNAPSHOT, target=_ANALYTICS, keys=["ano", "agrupador", "categoria"], stored_as_scd_type=1
)
