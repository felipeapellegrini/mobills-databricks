from pyspark import pipelines as dp
from pyspark.sql.window import Window
from pyspark.sql.functions import coalesce, col, concat, current_date, greatest, lit, nullif, quarter, sum, trunc, when

_TRANSACOES = "gold.transacoes"
_ORCAMENTOS = "gold.orcamentos"
_CATEGORIAS = "gold.categorias"

_SNAPSHOT = "_src_control_budget"
_ANALYTICS = "analytics.control_budget"

# investimentos: ficam fora de todas as métricas agregadas de despesas
_INVESTIMENTOS = "Viver o depois"
_SEM_CATEGORIA = "Sem categoria"

_KEYS = ["ano_mes", "agrupador", "categoria", "subcategoria"]


def _sem_categoria(c):
    return coalesce(nullif(col(c), lit("")), lit(_SEM_CATEGORIA)).alias(c)


@dp.materialized_view(name=_SNAPSHOT, private=True)
def _source():
    """Orçamento x despesas por subcategoria e mês, base da página "Reunião de Controle v2".

    Grão: ano_mes x agrupador x categoria x subcategoria (apenas natureza Despesas, sem "Viver o depois").
    - saldo_orcamento nunca é negativo: max(orcamento - despesas, 0) na subcategoria; os níveis acima
      (categoria, agrupador) são a soma dos saldos das subcategorias, então só os saldos positivos contam.
    - prc_* usam o mesmo denominador em todas as linhas do mês, então podem ser somados por categoria/agrupador.
    - saldo_orcamento só existe a partir do mês corrente: mês já fechado não terá mais gastos, então o saldo é 0.
    - despesas_previstas = despesas + saldo_orcamento (realizado + o que ainda falta gastar do orçamento).
    - prc_receitas_ano: despesas / receitas do ano inteiro; somável dentro do ano (página anual).
    - investimentos_mes: total de "Viver o depois" no mês, repetido em todas as linhas (como total_receitas_mes);
      não entra em nenhuma métrica de despesas, serve só para exibir a linha "Total investimentos".
    - trimestre: "T1".."T4" a partir de ano_mes, para o filtro de trimestre do dashboard.
    """
    trs = spark.read.table(_TRANSACOES)

    total_receitas = (
        trs.filter(col("natureza") == "Receitas").groupBy("ano_mes").agg(sum("valor").alias("total_receitas_mes"))
    )

    total_receitas_ano = (
        trs.filter(col("natureza") == "Receitas")
        .groupBy(trunc("ano_mes", "year").alias("ano"))
        .agg(sum("valor").alias("total_receitas_ano"))
    )

    investimentos = (
        trs.filter((col("natureza") == "Despesas") & (col("categoria") == _INVESTIMENTOS))
        .groupBy("ano_mes")
        .agg((-sum("valor")).alias("investimentos_mes"))
    )

    # despesas vêm negativas: inverte o sinal (sem abs) para que estornos abatam do total
    despesas = (
        trs.filter((col("natureza") == "Despesas") & (coalesce(col("categoria"), lit("")) != _INVESTIMENTOS))
        .select("ano_mes", *[_sem_categoria(c) for c in _KEYS[1:]], "valor")
        .groupBy(_KEYS)
        .agg((-sum("valor")).alias("despesas"))
    )

    cat = (
        spark.read.table(_CATEGORIAS)
        .filter(col("natureza") == "Despesas")
        .select(col("agrupador").alias("agrupador_cat"), "categoria", "subcategoria")
        .distinct()
    )

    # agrupador do cadastro de categorias (o mesmo das despesas); o da planilha só se a subcategoria não existir lá
    orcamentos = (
        spark.read.table(_ORCAMENTOS)
        .filter(col("categoria") != _INVESTIMENTOS)
        .join(cat, ["categoria", "subcategoria"], "left")
        .withColumn("agrupador", coalesce(col("agrupador_cat"), col("agrupador")))
        .select(col("data_orcamento").alias("ano_mes"), *[_sem_categoria(c) for c in _KEYS[1:]], "planejado")
        .groupBy(_KEYS)
        .agg(sum("planejado").alias("orcamento"))
    )

    mes = Window.partitionBy("ano_mes")

    return (
        orcamentos.join(despesas, _KEYS, "full")
        .select(
            *_KEYS,
            coalesce(col("orcamento"), lit(0.0)).alias("orcamento"),
            coalesce(col("despesas"), lit(0.0)).alias("despesas"),
        )
        .filter((col("orcamento") != 0) | (col("despesas") != 0))
        # sem orçamento não há saldo (evita que um estorno sem orçamento vire "saldo");
        # mês fechado não terá mais gastos, então o saldo dele é 0
        .withColumn(
            "saldo_orcamento",
            when(
                (col("orcamento") > 0) & (col("ano_mes") >= trunc(current_date(), "MM")),
                greatest(col("orcamento") - col("despesas"), lit(0.0)),
            ).otherwise(lit(0.0)),
        )
        # o que já foi gasto + o que ainda está orçado (saldo) = despesa prevista para o mês
        .withColumn("despesas_previstas", col("despesas") + col("saldo_orcamento"))
        .join(total_receitas, "ano_mes", "left")
        .join(investimentos, "ano_mes", "left")
        .withColumn("investimentos_mes", coalesce(col("investimentos_mes"), lit(0.0)))
        .withColumn("total_despesas_mes", sum("despesas").over(mes))
        .withColumn("prc_receitas", col("despesas") / nullif(col("total_receitas_mes"), lit(0)))
        .withColumn("prc_despesas", col("despesas") / nullif(col("total_despesas_mes"), lit(0)))
        .withColumn("ano", trunc("ano_mes", "year"))
        .join(total_receitas_ano, "ano", "left")
        .withColumn("prc_receitas_ano", col("despesas") / nullif(col("total_receitas_ano"), lit(0)))
        .drop("ano")
        .withColumn("trimestre", concat(lit("T"), quarter("ano_mes")))
    )


dp.create_streaming_table(name=_ANALYTICS)
dp.create_auto_cdc_from_snapshot_flow(source=_SNAPSHOT, target=_ANALYTICS, keys=_KEYS, stored_as_scd_type=1)
