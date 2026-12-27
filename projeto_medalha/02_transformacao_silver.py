import logging
from datetime import datetime
from pathlib import Path
import pandas as pd
import json

# ================= CAMINHOS DO DATA LAKE ===================
PASTA = Path(__file__).parent
PASTA_BRONZE = PASTA / "data_lake" / "bronze"
PASTA_SILVER = PASTA / "data_lake" / "silver"
PASTA_QUARENTENA = PASTA / "data_lake" / "quarentena"

# ================= CONFIGURAÇÃO DE LOGS ===================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(PASTA / "pipeline_medalha.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)


# ================= 1. TRANSFORMAÇÃO DE CLIENTES ===================
def limpar_clientes(caminho_bronze):
    logging.info("[SILVER - CLIENTES] Iniciando limpeza e validação...")
    df = pd.read_json(caminho_bronze, encoding="utf-8")
    total_entrada = len(df)

    # 1. Limpar espaços nas pontas e desmascarar vazios falsos ("" e "N/A")
    colunas_texto = ["id_cliente", "nome_cliente", "email", "segmento", "cidade", "data_registo"]
    valores_falsos = ["", "N/A", "n/a", "NULL", "null", "None"]

    for col in colunas_texto:
        df[col] = df[col].str.strip()
        df[col] = df[col].replace(valores_falsos, pd.NA)

    # 2. Padronizar chaves, e-mails, segmentos e cidades vazias
    df["id_cliente"] = df["id_cliente"].str.upper()

    # Remove espaços no meio do e-mail (ex: 'carlos.mendes @...') e passa para minúsculas
    df["email"] = df["email"].str.replace(" ", "", regex=False).str.lower()

    mapa_segmento = {
        "CORPORATIVO": "Corporativo",
        "PME": "PME",
        "RETALHO": "Retalho"
    }
    df["segmento"] = df["segmento"].str.upper().map(mapa_segmento).fillna("Outros")
    df["cidade"] = df["cidade"].fillna("Não Informada")

    # 3. Converter datas (aceita AAAA-MM-DD e DD/MM/AAAA; texto inválido vira NaT)
    datas_iso = pd.to_datetime(df["data_registo"], format="%Y-%m-%d", errors="coerce")
    datas_pt = pd.to_datetime(df["data_registo"], format="%d/%m/%Y", errors="coerce")
    df["data_registo"] = datas_iso.fillna(datas_pt)

    # 4. Desduplicar mantendo o registo com a data mais recente (caso do C012 em Talatona)
    antes_dedup = len(df)
    df = df.sort_values(by="data_registo", ascending=True, na_position="first")
    df = df.drop_duplicates(subset=["id_cliente"], keep="last")
    df = df.sort_values(by="id_cliente").reset_index(drop=True)
    duplicados_removidos = antes_dedup - len(df)

    # 5. Regras de Quarentena: anotar o motivo exato de cada erro fatal
    df["_motivo_rejeicao"] = ""
    df.loc[df["id_cliente"].isna(), "_motivo_rejeicao"] += "ID do cliente em falta; "
    df.loc[df["nome_cliente"].isna(), "_motivo_rejeicao"] += "Nome do cliente em falta; "
    df.loc[df["email"].isna() | ~df["email"].str.contains("@", na=False), "_motivo_rejeicao"] += "E-mail ausente ou sem @; "
    df.loc[df["data_registo"].isna(), "_motivo_rejeicao"] += "Data de registo inválida; "
    df["_motivo_rejeicao"] = df["_motivo_rejeicao"].str.strip("; ")

    # Separar aprovados (sem motivo de erro) dos rejeitados (com motivo de erro)
    mascara_erro = df["_motivo_rejeicao"] != ""
    df_quarentena = df[mascara_erro].copy()
    df_silver = df[~mascara_erro].drop(columns=["_motivo_rejeicao"]).copy()

    # Carimbo de auditoria da Camada Silver
    df_silver["_processado_em"] = datetime.now().isoformat(timespec="seconds")

    logging.info(
        f"[SILVER - CLIENTES] Reconciliação -> Entrada: {total_entrada} | "
        f"Duplicados: {duplicados_removidos} | Quarentena: {len(df_quarentena)} | "
        f"Aprovados: {len(df_silver)}"
    )
    return df_silver, df_quarentena


# ================= 2. TRANSFORMAÇÃO DE PRODUTOS ===================
def limpar_produtos(caminho_bronze):
    logging.info("[SILVER - PRODUTOS] Iniciando limpeza e validação...")
    df = pd.read_json(caminho_bronze, encoding="utf-8")
    total_entrada_produto = len(df)

    # 1. Limpar espaços nas pontas e converter vazios disfarçados em Nulo Real (pd.NA)
    colunas_texto = [
        "id_produto", "nome_produto", "categoria",
        "custo_unitario", "preco_venda", "ativo", "atualizado_em"
    ]
    valores_falsos = ["", "N/A", "n/a", "NULL", "null", "None", "nan", "NaN"]

    for col in colunas_texto:
        df[col] = df[col].astype("string").str.strip()
        df[col] = df[col].replace(valores_falsos, pd.NA)

    # 2. Uniformização dos IDs (fora do ciclo for)
    df["id_produto"] = df["id_produto"].str.upper()

    # 3. Uniformização dos números: remover 'Kz', trocar ',' por '.' e converter para float
    for col in ["custo_unitario", "preco_venda"]:
        texto_limpo = (
            df[col]
            .str.replace("Kz", "", regex=False)
            .str.replace(",", ".", regex=False)
            .str.strip()
        )
        df[col] = pd.to_numeric(texto_limpo, errors="coerce")

    # 4. Converter as colunas de datas para datetime
    for col in ["atualizado_em", "_ingerido_em"]:
        df[col] = pd.to_datetime(df[col], errors="coerce")

    # 5. Uniformização das categorias com dicionário (.map)
    mapa_categoria = {
        "INFORMATICA": "Informática",
        "INFORMÁTICA": "Informática",
        "REDES": "Redes",
        "ACESSORIOS": "Acessórios",
        "ACESSÓRIOS": "Acessórios",
        "INFRAESTRUTURA": "Infraestrutura",
        "PERIFERICOS": "Periféricos",
        "PERIFÉRICOS": "Periféricos",
        "ARMAZENAMENTO": "Armazenamento",
        "SEGURANCA": "Segurança",
        "SEGURANÇA": "Segurança",
        "TESTE": "Teste"
    }
    df["categoria"] = df["categoria"].str.upper().map(mapa_categoria).fillna("Outros")

    # 6. Padronizar estado booleano ('ativo')
    mapa_ativo = {
        "SIM": True, "S": True, "1": True, "TRUE": True,
        "NAO": False, "NÃO": False, "N": False, "0": False, "FALSE": False
    }
    df["ativo"] = df["ativo"].str.upper().map(mapa_ativo)

    # 7. Desduplicar mantendo a versão mais recente por id_produto
    antes_dedup = len(df)
    df = df.sort_values(by="atualizado_em", ascending=True, na_position="first")
    df = df.drop_duplicates(subset=["id_produto"], keep="last")
    df = df.sort_values(by="id_produto").reset_index(drop=True)
    duplicados_removidos = antes_dedup - len(df)

    # 8. Regras de Quarentena
    df["_motivo_rejeicao"] = ""
    df.loc[df["id_produto"].isna(), "_motivo_rejeicao"] += "ID do produto em falta; "
    df.loc[df["nome_produto"].isna(), "_motivo_rejeicao"] += "Nome do produto em falta; "
    df.loc[df["categoria"] == "Teste", "_motivo_rejeicao"] += "Registo de teste interno de TI; "
    df.loc[df["custo_unitario"].isna() | (df["custo_unitario"] <= 0), "_motivo_rejeicao"] += "Custo unitário ausente ou <= 0; "
    df.loc[df["preco_venda"].isna() | (df["preco_venda"] <= 0), "_motivo_rejeicao"] += "Preço de venda ausente ou <= 0; "
    df.loc[df["ativo"].isna(), "_motivo_rejeicao"] += "Valor booleano 'ativo' inválido; "
    df.loc[df["atualizado_em"].isna(), "_motivo_rejeicao"] += "Data de atualização inválida; "
    df["_motivo_rejeicao"] = df["_motivo_rejeicao"].str.strip("; ")

    # Separar Aprovados vs. Quarentena e impor tipo bool estrito na Silver
    mascara_erro = df["_motivo_rejeicao"] != ""
    df_quarentena = df[mascara_erro].copy()
    df_silver = df[~mascara_erro].drop(columns=["_motivo_rejeicao"]).copy()

    df_silver["ativo"] = df_silver["ativo"].astype(bool)
    df_silver["_processado_em"] = datetime.now().isoformat(timespec="seconds")

    logging.info(
        f"[SILVER - PRODUTOS] Reconciliação -> Entrada: {total_entrada_produto} | "
        f"Duplicados: {duplicados_removidos} | Quarentena: {len(df_quarentena)} | "
        f"Aprovados: {len(df_silver)}"
    )
    return df_silver, df_quarentena


# ================= 3. TRANSFORMAÇÃO DE PEDIDOS ===================
def limpar_pedidos(caminho_bronze, df_clientes_silver, df_produtos_silver):
    logging.info("[SILVER - PEDIDOS] Iniciando limpeza e validação...")
    
    # 0. Ler e achatar (flatten) o JSON aninhado vindo da API
    with open(caminho_bronze, "r", encoding="utf-8") as f:
        dados_brutos = json.load(f)

    df = pd.json_normalize(dados_brutos)
    total_entrada = len(df)

    # Renomear as chaves achatadas para o padrão tabular plano
    mapa_colunas = {
        "cliente.id_cliente": "id_cliente",
        "item.id_produto": "id_produto",
        "item.quantidade": "quantidade",
        "item.desconto_pct": "desconto_pct",
        "pagamento.metodo": "metodo_pagamento",
        "pagamento.status": "status"
    }
    df = df.rename(columns=mapa_colunas)

    # Garantir que as colunas esperadas existem mesmo se algum JSON vier incompleto
    colunas_obrigatorias = [
        "id_pedido", "id_cliente", "id_produto",
        "quantidade", "desconto_pct", "status", "data_pedido"
    ]
    for col in colunas_obrigatorias:
        if col not in df.columns:
            df[col] = pd.NA

    # Caso algum registo malformado tenha deixado o dicionário pai residual, removemos para não quebrar o Parquet
    colunas_aninhadas_residuais = [c for c in ["cliente", "item", "pagamento"] if c in df.columns]
    if colunas_aninhadas_residuais:
        df = df.drop(columns=colunas_aninhadas_residuais)

    # 1. Limpar espaços e converter vazios disfarçados em Nulo Real (pd.NA)
    colunas_texto = [
        "id_pedido", "id_cliente", "id_produto",
        "quantidade", "desconto_pct", "status", "data_pedido",
        "canal", "metodo_pagamento"
    ]
    valores_falsos = ["", "N/A", "n/a", "NULL", "null", "None", "nan", "NaN"]

    for col in colunas_texto:
        if col in df.columns:
            df[col] = df[col].astype("string").str.strip()
            df[col] = df[col].replace(valores_falsos, pd.NA)

    # 2. Padronizar todas as chaves (Primária e Estrangeiras)
    for col_chave in ["id_pedido", "id_cliente", "id_produto"]:
        df[col_chave] = df[col_chave].str.upper()

    # 3. Limpar e converter números (quantidade e desconto_pct)
    df["quantidade"] = pd.to_numeric(df["quantidade"], errors="coerce")

    desconto_limpo = (
        df["desconto_pct"]
        .str.replace("%", "", regex=False)
        .str.replace(",", ".", regex=False)
        .str.strip()
    )
    # Desconto vazio é erro recuperável -> assume 0.0 (sem desconto)
    df["desconto_pct"] = pd.to_numeric(desconto_limpo, errors="coerce").fillna(0.0)

    # 4. Padronizar status do pedido e converter datas
    mapa_status = {
        "CONCLUIDO": "Concluído",
        "CONCLUÍDO": "Concluído",
        "PAGO": "Concluído",
        "ENTREGUE": "Concluído",
        "PENDENTE": "Pendente",
        "EM PROCESSAMENTO": "Pendente",
        "AGUARDANDO": "Pendente",
        "CANCELADO": "Cancelado",
        "DEVOLVIDO": "Cancelado",
        "ESTORNADO": "Cancelado",
        "FALHOU": "Cancelado"
    }
    df["status"] = df["status"].str.upper().map(mapa_status).fillna("Desconhecido")
    df["data_pedido"] = pd.to_datetime(df["data_pedido"], format="mixed", dayfirst=True, errors="coerce")

    if "_ingerido_em" in df.columns:
        df["_ingerido_em"] = pd.to_datetime(df["_ingerido_em"], errors="coerce")

    # 5. Desduplicar mantendo a versão mais recente por id_pedido
    antes_dedup = len(df)
    df = df.sort_values(by="data_pedido", ascending=True, na_position="first")
    df = df.drop_duplicates(subset=["id_pedido"], keep="last")
    df = df.sort_values(by="id_pedido").reset_index(drop=True)
    duplicados_removidos = antes_dedup - len(df)

    # 6. Preparar conjuntos de chaves válidas da Silver (Integridade Referencial)
    clientes_validos = set(df_clientes_silver["id_cliente"])
    produtos_validos = set(df_produtos_silver["id_produto"])

    # 7. Regras de Quarentena (Qualidade + Integridade Referencial)
    df["_motivo_rejeicao"] = ""
    df.loc[df["id_pedido"].isna(), "_motivo_rejeicao"] += "ID do pedido em falta; "
    df.loc[df["id_cliente"].isna(), "_motivo_rejeicao"] += "ID do cliente em falta; "
    df.loc[df["id_produto"].isna(), "_motivo_rejeicao"] += "ID do produto em falta; "
    df.loc[df["quantidade"].isna() | (df["quantidade"] <= 0), "_motivo_rejeicao"] += "Quantidade ausente ou <= 0; "
    df.loc[(df["desconto_pct"] < 0) | (df["desconto_pct"] > 100), "_motivo_rejeicao"] += "Desconto fora do intervalo 0-100%; "
    df.loc[df["data_pedido"].isna(), "_motivo_rejeicao"] += "Data do pedido inválida; "
    df.loc[df["status"] == "Desconhecido", "_motivo_rejeicao"] += "Status do pedido desconhecido; "

    # Verificação de Integridade Referencial (só acusa se o ID não for nulo, para não duplicar motivo)
    df.loc[
        df["id_cliente"].notna() & ~df["id_cliente"].isin(clientes_validos),
        "_motivo_rejeicao"
    ] += "Cliente não encontrado na Silver (órfão); "

    df.loc[
        df["id_produto"].notna() & ~df["id_produto"].isin(produtos_validos),
        "_motivo_rejeicao"
    ] += "Produto não encontrado na Silver (órfão/quarentena); "

    df["_motivo_rejeicao"] = df["_motivo_rejeicao"].str.strip("; ")

    # 8. Separar Aprovados vs. Quarentena e impor tipo inteiro na quantidade
    mascara_erro = df["_motivo_rejeicao"] != ""
    df_quarentena = df[mascara_erro].copy()
    df_silver = df[~mascara_erro].drop(columns=["_motivo_rejeicao"]).copy()

    df_silver["quantidade"] = df_silver["quantidade"].astype(int)
    df_silver["_processado_em"] = datetime.now().isoformat(timespec="seconds")

    logging.info(
        f"[SILVER - PEDIDOS] Reconciliação -> Entrada: {total_entrada} | "
        f"Duplicados: {duplicados_removidos} | Quarentena: {len(df_quarentena)} | "
        f"Aprovados: {len(df_silver)}"
    )
    return df_silver, df_quarentena


if __name__ == "__main__":
    PASTA_SILVER.mkdir(parents=True, exist_ok=True)
    PASTA_QUARENTENA.mkdir(parents=True, exist_ok=True)

    # --- 1. Execução Clientes (Mestre 1) ---
    df_cli_silver, df_cli_quarentena = limpar_clientes(PASTA_BRONZE / "bronze_clientes.json")
    df_cli_silver.to_parquet(PASTA_SILVER / "silver_clientes.parquet", index=False)
    df_cli_quarentena.to_csv(PASTA_QUARENTENA / "quarentena_clientes.csv", sep=";", index=False, encoding="utf-8-sig")

    # --- 2. Execução Produtos (Mestre 2) ---
    df_prod_silver, df_prod_quarentena = limpar_produtos(PASTA_BRONZE / "bronze_produtos.json")
    df_prod_silver.to_parquet(PASTA_SILVER / "silver_produtos.parquet", index=False)
    df_prod_quarentena.to_csv(PASTA_QUARENTENA / "quarentena_produtos.csv", sep=";", index=False, encoding="utf-8-sig")

    # --- 3. Execução Pedidos (Transacional - depende de Clientes e Produtos!) ---
    df_ped_silver, df_ped_quarentena = limpar_pedidos(
        PASTA_BRONZE / "bronze_pedidos.json",
        df_cli_silver,
        df_prod_silver
    )
    df_ped_silver.to_parquet(PASTA_SILVER / "silver_pedidos.parquet", index=False)
    df_ped_quarentena.to_csv(PASTA_QUARENTENA / "quarentena_pedidos.csv", sep=";", index=False, encoding="utf-8-sig")

    print("\n--- PEDIDOS APROVADOS NA SILVER ---")
    print(df_ped_silver.to_string())

    print("\n--- PEDIDOS ENVIADOS PARA QUARENTENA ---")
    print(df_ped_quarentena[["id_pedido", "id_cliente", "id_produto", "quantidade", "status", "_motivo_rejeicao"]].to_string())













































"""
# 2. Função "Lupa": apenas lê o JSON e mostra o diagnóstico no ecrã
def inspecionar_bronze(nome_entidade, caminho_json):
    # Transforma o ficheiro JSON numa tabela Pandas (df)
    df = pd.read_json(caminho_json, encoding="utf-8")

    print("\n=======================================================")
    print(f"TABELA: {nome_entidade} | Linhas: {df.shape[0]} | Colunas: {df.shape[1]}")
    print("=======================================================")

    print("\n--- 1. Tipos de cada coluna ---")
    print(df.dtypes)

    print("\n--- 2. Quantidade de valores vazios (nulos) por coluna ---")
    print(df.isna().sum())

    print("\n--- 3. Dados completos da tabela ---")
    print(df.to_string())


if __name__ == "__main__":
    # Passamos a mesma "lupa" nos 3 ficheiros da Bronze
    inspecionar_bronze("CLIENTES", PASTA_BRONZE / "bronze_clientes.json")
    inspecionar_bronze("PRODUTOS", PASTA_BRONZE / "bronze_produtos.json")
    inspecionar_bronze("PEDIDOS", PASTA_BRONZE / "bronze_pedidos.json")
"""
