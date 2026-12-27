import logging
from datetime import datetime
from pathlib import Path
import pandas as pd

# ================= CAMINHOS DO DATA LAKE ===================
PASTA = Path(__file__).parent
PASTA_SILVER = PASTA / "data_lake" / "silver"
PASTA_GOLD = PASTA / "data_lake" / "gold"

# ================= CONFIGURAÇÃO DE LOGS ===================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(PASTA / "pipeline_medalha.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)


# ================= 1. DIMENSÕES (STAR SCHEMA PARA POWER BI) ===================
def construir_dimensoes(df_clientes, df_produtos, df_pedidos):
    logging.info("[GOLD - BI DIMENSÕES] Preparando Dimensões Clientes, Produtos e Calendário...")
    agora = datetime.now().isoformat(timespec="seconds")

    dim_clientes = df_clientes[
        ["id_cliente", "nome_cliente", "email", "segmento", "cidade", "data_registo"]
    ].copy()
    dim_clientes["_gerado_em"] = agora

    dim_produtos = df_produtos[
        ["id_produto", "nome_produto", "categoria", "custo_unitario", "preco_venda", "ativo"]
    ].copy()
    dim_produtos["_gerado_em"] = agora

    data_min = df_pedidos["data_pedido"].min().floor("D")
    data_max = df_pedidos["data_pedido"].max().floor("D")
    datas = pd.date_range(start=data_min, end=data_max, freq="D")
    dim_calendario = pd.DataFrame({"data": datas})
    dim_calendario["ano"] = dim_calendario["data"].dt.year
    dim_calendario["mes"] = dim_calendario["data"].dt.month
    dim_calendario["ano_mes"] = dim_calendario["data"].dt.to_period("M").astype(str)
    dim_calendario["trimestre"] = "T" + dim_calendario["data"].dt.quarter.astype(str)
    dim_calendario["fim_de_semana"] = dim_calendario["data"].dt.dayofweek >= 5
    dim_calendario["_gerado_em"] = agora
    
    return dim_clientes, dim_produtos, dim_calendario


# ================= 2. TABELA FATO (STAR SCHEMA PARA POWER BI) ===================
def construir_fato_pedidos(df_pedidos, df_produtos):
    logging.info("[GOLD - BI FATO] Calculando métricas financeiras oficiais (Fonte Única da Verdade)...")
    total_entrada = len(df_pedidos)

    # Traz apenas preço e custo para calcular métricas aditivas; textos ficam nas Dimensões
    precos = df_produtos[["id_produto", "custo_unitario", "preco_venda"]]
    fato = df_pedidos.merge(precos, on="id_produto", how="left", validate="many_to_one")

    fato["data"] = fato["data_pedido"].dt.floor("D")

    # Matemática oficial centralizada
    fato["valor_bruto"] = (fato["quantidade"] * fato["preco_venda"]).round(2)
    fato["valor_desconto"] = (fato["valor_bruto"] * (fato["desconto_pct"] / 100)).round(2)
    fato["receita_liquida"] = (fato["valor_bruto"] - fato["valor_desconto"]).round(2)
    fato["custo_total"] = (fato["quantidade"] * fato["custo_unitario"]).round(2)
    fato["lucro_bruto"] = (fato["receita_liquida"] - fato["custo_total"]).round(2)

    colunas_fato = [
        "id_pedido", "id_cliente", "id_produto", "data", "status",
        "quantidade", "preco_venda", "custo_unitario", "desconto_pct",
        "valor_bruto", "valor_desconto", "receita_liquida", "custo_total", "lucro_bruto"
    ]
    fato = fato[colunas_fato].copy()
    fato["_gerado_em"] = datetime.now().isoformat(timespec="seconds")

    logging.info(f"[GOLD - BI FATO] Reconciliação -> Entrada: {total_entrada} | Saída Fato: {len(fato)}")
    return fato


# ================= 3. DATA MART FINANCEIRO (EXECUTIVO / EXCEL) ===================
def construir_datamart_financeiro(fato_pedidos):
    logging.info("[GOLD - DATA MART] Agregando KPIs mensais de vendas concluídas...")

    concluidos = fato_pedidos[fato_pedidos["status"] == "Concluído"].copy()
    concluidos["ano_mes"] = concluidos["data"].dt.to_period("M").astype(str)

    dm_fin = (
        concluidos.groupby("ano_mes", as_index=False)
        .agg(
            total_pedidos=("id_pedido", "count"),
            itens_vendidos=("quantidade", "sum"),
            receita_bruta=("valor_bruto", "sum"),
            total_descontos=("valor_desconto", "sum"),
            receita_liquida=("receita_liquida", "sum"),
            custo_total=("custo_total", "sum"),
            lucro_bruto=("lucro_bruto", "sum")
        )
        .sort_values("ano_mes")
    )

    dm_fin["ticket_medio"] = (dm_fin["receita_liquida"] / dm_fin["total_pedidos"]).round(2)
    receita_segura = dm_fin["receita_liquida"].replace(0, pd.NA)
    dm_fin["margem_lucro_pct"] = ((dm_fin["lucro_bruto"] / receita_segura) * 100).round(2).fillna(0.0)
    dm_fin["_gerado_em"] = datetime.now().isoformat(timespec="seconds")

    return dm_fin


# ================= 4. OBT ENRIQUECIDA (AGENTES DE IA / EXPLORAÇÃO) ===================
def construir_obt_vendas(fato_pedidos, dim_clientes, dim_produtos):
    logging.info("[GOLD - OBT / IA] Construindo One Big Table desnormalizada...")

    # Reaproveita a Fato já calculada (garante que a OBT tem exatamente os mesmos valores do BI!)
    cli_ctx = dim_clientes[["id_cliente", "nome_cliente", "segmento", "cidade", "data_registo"]]
    prod_ctx = dim_produtos[["id_produto", "nome_produto", "categoria", "ativo"]]

    obt = fato_pedidos.drop(columns=["_gerado_em"]).merge(
        cli_ctx, on="id_cliente", how="left", validate="many_to_one"
    )
    obt = obt.merge(
        prod_ctx, on="id_produto", how="left", validate="many_to_one"
    )

    # Atributos temporais e contextuais úteis para consultas em linguagem natural (LLMs) e EDA
    obt["ano_mes"] = obt["data"].dt.to_period("M").astype(str)
    obt["dia_semana_num"] = obt["data"].dt.dayofweek
    obt["fim_de_semana"] = obt["dia_semana_num"] >= 5
    obt["dias_desde_registo_cliente"] = (obt["data"] - obt["data_registo"].dt.floor("D")).dt.days

    receita_segura = obt["receita_liquida"].replace(0, pd.NA)
    obt["margem_lucro_pct"] = ((obt["lucro_bruto"] / receita_segura) * 100).round(2).fillna(0.0)
    obt["_gerado_em"] = datetime.now().isoformat(timespec="seconds")

    logging.info(f"[GOLD - OBT / IA] OBT gerada com {len(obt)} linhas e {len(obt.columns)} colunas.")
    return obt


# ================= 5. FEATURE TABLE DE CLIENTES (MACHINE LEARNING) ===================
def construir_features_ml_clientes(obt_vendas, dim_clientes):
    logging.info("[GOLD - ML FEATURES] Calculando matriz RFM e comportamento por cliente (sem PII)...")

    # Data de referência do dataset (última data de pedido registada) para calcular Recência
    data_ref = obt_vendas["data"].max()

    # Separar comportamento de compras concluídas vs. histórico de cancelamentos
    concluidos = obt_vendas[obt_vendas["status"] == "Concluído"]

    metricas_compra = (
        concluidos.groupby("id_cliente", as_index=False)
        .agg(
            frequencia_compras=("id_pedido", "count"),
            itens_comprados=("quantidade", "sum"),
            valor_monetario_total=("receita_liquida", "sum"),
            lucro_gerado_total=("lucro_bruto", "sum"),
            desconto_medio_pct=("desconto_pct", "mean"),
            categorias_distintas=("categoria", "nunique"),
            ultima_compra=("data", "max")
        )
    )
    metricas_compra["recencia_dias"] = (data_ref - metricas_compra["ultima_compra"]).dt.days
    metricas_compra["ticket_medio"] = (
        metricas_compra["valor_monetario_total"] / metricas_compra["frequencia_compras"]
    ).round(2)

    # Taxa de cancelamento por cliente (sinal forte para modelos de risco/churn)
    status_cli = (
        obt_vendas.assign(foi_cancelado=(obt_vendas["status"] == "Cancelado").astype(int))
        .groupby("id_cliente", as_index=False)
        .agg(
            total_interacoes=("id_pedido", "count"),
            pedidos_cancelados=("foi_cancelado", "sum")
        )
    )
    status_cli["taxa_cancelamento"] = (
        status_cli["pedidos_cancelados"] / status_cli["total_interacoes"]
    ).round(4)

    # Base: TODOS os clientes da Dimensão (mesmo quem nunca concluiu compra), SEM nome e SEM e-mail (proteção PII)
    base_ml = dim_clientes[["id_cliente", "segmento", "cidade", "data_registo"]].copy()
    base_ml["tempo_casa_dias"] = (data_ref - base_ml["data_registo"].dt.floor("D")).dt.days

    features = base_ml.merge(metricas_compra, on="id_cliente", how="left", validate="one_to_one")
    features = features.merge(status_cli[["id_cliente", "taxa_cancelamento"]], on="id_cliente", how="left", validate="one_to_one")

    # Clientes sem compras concluídas recebem 0 nas métricas de volume e -1 na recência (padrão numérico limpo para ML)
    cols_zero = [
        "frequencia_compras", "itens_comprados", "valor_monetario_total",
        "lucro_gerado_total", "desconto_medio_pct", "categorias_distintas",
        "ticket_medio", "taxa_cancelamento"
    ]
    for col in cols_zero:
        features[col] = features[col].fillna(0.0).round(2)

    features["recencia_dias"] = features["recencia_dias"].fillna(-1).astype(int)
    features["frequencia_compras"] = features["frequencia_compras"].astype(int)
    features["itens_comprados"] = features["itens_comprados"].astype(int)
    features["categorias_distintas"] = features["categorias_distintas"].astype(int)

    # Remover datas brutas para deixar apenas features tabulares prontas para treino
    features = features.drop(columns=["data_registo", "ultima_compra"])
    features["_gerado_em"] = datetime.now().isoformat(timespec="seconds")

    logging.info(f"[GOLD - ML FEATURES] Matriz de ML gerada para {len(features)} clientes.")
    return features


if __name__ == "__main__":
    PASTA_GOLD.mkdir(parents=True, exist_ok=True)

    # 1. Leitura da Camada Silver
    df_cli_silver = pd.read_parquet(PASTA_SILVER / "silver_clientes.parquet")
    df_prod_silver = pd.read_parquet(PASTA_SILVER / "silver_produtos.parquet")
    df_ped_silver = pd.read_parquet(PASTA_SILVER / "silver_pedidos.parquet")

    # 2. Construção dos 3 Pilares da Camada Gold (BI + Data Mart + IA/ML)
    dim_cli, dim_prod, dim_cal = construir_dimensoes(df_cli_silver, df_prod_silver, df_ped_silver)
    fato_ped = construir_fato_pedidos(df_ped_silver, df_prod_silver)
    dm_fin = construir_datamart_financeiro(fato_ped)
    obt_vendas = construir_obt_vendas(fato_ped, dim_cli, dim_prod)
    ml_clientes = construir_features_ml_clientes(obt_vendas, dim_cli)

    # 3. Reconciliação Global da Gold (Fato vs. OBT vs. Data Mart)
    rec_fato = fato_ped.loc[fato_ped["status"] == "Concluído", "receita_liquida"].sum()
    rec_obt = obt_vendas.loc[obt_vendas["status"] == "Concluído", "receita_liquida"].sum()
    rec_dm = dm_fin["receita_liquida"].sum()
    logging.info(
        f"[GOLD - RECONCILIAÇÃO GLOBAL] Receita Concluída -> "
        f"Fato BI: {rec_fato:.2f} | OBT IA: {rec_obt:.2f} | Data Mart: {rec_dm:.2f}"
    )

    # 4. Persistência Organizada na Gold
    # Entregáveis Power BI (Star Schema)
    dim_cli.to_parquet(PASTA_GOLD / "gold_dim_clientes.parquet", index=False)
    dim_prod.to_parquet(PASTA_GOLD / "gold_dim_produtos.parquet", index=False)
    dim_cal.to_parquet(PASTA_GOLD / "gold_dim_calendario.parquet", index=False)
    fato_ped.to_parquet(PASTA_GOLD / "gold_fato_pedidos.parquet", index=False)

    # Entregável Executivo (Data Mart)
    dm_fin.to_parquet(PASTA_GOLD / "gold_dm_financeiro_mensal.parquet", index=False)

    # Entregáveis IA & Machine Learning (OBT + Feature Table)
    obt_vendas.to_parquet(PASTA_GOLD / "gold_obt_vendas.parquet", index=False)
    ml_clientes.to_parquet(PASTA_GOLD / "gold_ml_features_clientes.parquet", index=False)

    print("\n--- AMOSTRA: FEATURE TABLE DE CLIENTES PARA IA / ML ---")
    print(ml_clientes.drop(columns=["_gerado_em"]).head(10).to_string(index=False))