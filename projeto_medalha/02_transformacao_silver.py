import logging
from datetime import datetime
from pathlib import Path
import pandas as pd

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



# ================= 1. TRANSFORMAÇÃO DE PRODUTOS ===================


def limpar_produtos(caminho_bronze):
    logging.info("[SILVER - PRODUTO] Iniciando limpeza e validação...")
    df=pd.read_json(caminho_bronze,encoding="utf-8")
    total_entrada_produto=len(df)

 
################## TRANSFORMACAO #####################


# 1. Limpar espaços nas pontas e converter vazios disfarçados em Nulo Real (pd.NA)
    colunas_texto=[
    "id_produto", "nome_produto", "categoria",
        "custo_unitario", "preco_venda", "ativo", "atualizado_em"
]

    valores_falsos=["", "N/A", "n/a", "NULL", "null", "None", "nan", "NaN"]

    for col in colunas_texto:
        df[col] = df[col].astype("string").str.strip()
        df[col] = df[col].replace(valores_falsos, pd.NA)

# 2. Uniformizacao dos IDS ( removendo minusculas e espacos)

        df["id_produto"]= df["id_produto"].str.strip().str.upper()


# 3. Uniformizacao os numeros, removendo espacos, moedas(kz), substituindo (.) por (,) 
    
    for col in["custo_unitario","preco_venda"]:
        texto_limpo=(
        df[col].str.replace("Kz","",regex=False).str.replace(",",".",regex=False).str.strip())
    df[col]=pd.to_numeric(texto_limpo,errors="coerce")

# 4. Converter as colunas dadtas para dados do tipo datas

    for col in ["atualizado_em", "_ingerido_em"]:
        df[col] = pd.to_datetime(df[col], errors="coerce")


#5. Uniformizacao das categorias criando um dicionario de pavras com o metodo map

    mapa_categoria={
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

    df["categoria"]=df["categoria"].str.strip().str.upper().map(mapa_categoria).fillna("Outros")


# 6. Padronizar estado booleano ('ativo')
    mapa_ativo={

    "SIM": True, "S": True, "1": True, "TRUE": True,
        "NAO": False, "NÃO": False, "N": False, "0": False, "FALSE": False

}
    df["ativo"]=df["ativo"].str.strip().str.upper().map(mapa_ativo)

# Desduplicar os IDS_PRODUTOS
    antes_dedup = len(df)
    df= df.sort_values(by="atualizado_em", ascending=True, na_position="first")
    df=df.drop_duplicates(subset=["id_produto"],keep="last")
    df=df.sort_values(by="id_produto").reset_index(drop=True)
    duplicados_removidos = antes_dedup - len(df)
  











































if __name__ == "__main__":
    PASTA_SILVER.mkdir(parents=True, exist_ok=True)
    PASTA_QUARENTENA.mkdir(parents=True, exist_ok=True)

    df_clientes_silver, df_clientes_quarentena = limpar_clientes(
        PASTA_BRONZE / "bronze_clientes.json"
    )

    # Grava Aprovados em Parquet (para o Data Lake) e Rejeitados em CSV (para humanos no Excel)
    df_clientes_silver.to_parquet(PASTA_SILVER / "silver_clientes.parquet", index=False)
    df_clientes_quarentena.to_csv(
        PASTA_QUARENTENA / "quarentena_clientes.csv",
        sep=";",
        index=False,
        encoding="utf-8-sig"
    )

    print("\n--- CLIENTES APROVADOS NA SILVER (16 esperados) ---")
    print(df_clientes_silver.to_string())

    print("\n--- CLIENTES ENVIADOS PARA QUARENTENA (4 esperados) ---")
    print(df_clientes_quarentena[["id_cliente", "nome_cliente", "email", "_motivo_rejeicao"]].to_string())




















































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
