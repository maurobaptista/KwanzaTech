import csv
import logging
import json
from pathlib import Path
from datetime import datetime
import os
import psycopg
from psycopg.rows import dict_row
from dotenv import load_dotenv
import requests


# Esta alteração foi feita directamente no GitHub


PASTA = Path(__file__).parent
PASTA_BRONZE = PASTA / "data_lake" / "bronze"
#carregando as credencias da pasta .env
load_dotenv(PASTA/".env")
url_bd = os.getenv("DATABASE_URL", "")
API_PEDIDOS_URL = os.getenv("API_PEDIDOS_URL")
API_PEDIDOS_KEY = os.getenv("API_PEDIDOS_KEY")


#=================CONFIGURACAO DE LOGS ===================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(PASTA / "pipeline_medalha.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)

#================================ Extracao do CSV===========
def extrair_csv (caminho):

    dados=[]
   
    logging.info(f"iniciando  o carregamento da fonte {caminho}")
    try:
        with open(caminho, "r", encoding="utf-8") as ficheiro:
            leitor=csv.DictReader(ficheiro,delimiter=";")
            for linha in leitor:
                linha["_fonte"]="csv_clientes_crm"
                linha["_ingerido_em"]= datetime.now().isoformat(timespec="seconds")
                dados.append(dict(linha))
               
        logging.info(f"[BRONZE] CSV extraído com sucesso: {len(dados)} linhas lidas.")
        return dados
         
    except FileNotFoundError as e :
       logging.error(f"Erro crítico: Ficheiro não encontrado em '{caminho}' | Erro: {e}")
       return None



#====================== Extracao do NEON POSTGRES =====================


def extrair_postgres(url_bd):
    logging.info("[BRONZE] Conectando ao PostgreSQL (Neon)...")
    try:
        with psycopg.connect(url_bd) as conexao:
            with conexao.cursor(row_factory=dict_row) as cursor:
                cursor.execute("SELECT * FROM erp_produtos;")
                dados = cursor.fetchall()

        # Adiciona as duas colunas de auditoria da Bronze em cada linha
        for linha in dados:
            linha["_fonte"] = "neon_erp_produtos"
            linha["_ingerido_em"] = datetime.now().isoformat(timespec="seconds")

        logging.info(f"[BRONZE] Postgres extraído com sucesso: {len(dados)} linhas lidas.")
        return dados

    except psycopg.Error as e:
        logging.error(f"Erro crítico no PostgreSQL: {e}")
        return None

#====================== Extracao da API =====================

def extrair_api(url_api, chave_api):

    logging.info("[BRONZE] Consultando API Privada de Pedidos (JSONBin)...")

    cabecalhos={
            "X-Master-Key": chave_api
    }

    try:

        resposta=requests.get(url_api,
       headers=cabecalhos, timeout=15)

        resposta.raise_for_status()

        logging.info("iniciando a conversao para JSON ")
        pacote=resposta.json()

        # essa extracao e baseado nos resultados e saida da api, tal como se seleciona uma chave em um dicionario
        dados = pacote.get("record", pacote).get("pedidos", [])

        for linha in dados:
            linha["_fonte"] = "api_ecommerce_pedidos"
            linha["_ingerido_em"] = datetime.now().isoformat(
                timespec="seconds"
            )

        logging.info(
            f"[BRONZE] API extraída com sucesso: {len(dados)} pedidos lidos."
        )

        return dados


    except requests.exceptions.Timeout:
        logging.error("A API excedeu o tempo limite de resposta.")

    except requests.exceptions.ConnectionError:
        logging.error("Não foi possível estabelecer ligação com a API.")

    except requests.exceptions.HTTPError as erro:
        logging.error(f"Erro HTTP na API: {erro}")

    except requests.exceptions.JSONDecodeError:
        logging.error("A API devolveu uma resposta que não é JSON válido.")

    except requests.exceptions.RequestException as erro:
        logging.error(f"Erro na requisição à API: {erro}")

    return None


#====================== Guardar bronze ===========================

def guardar_bronze(dados, caminho_destino):
    try:
        with open(caminho_destino, "w", encoding="utf-8") as ficheiro:
            json.dump(dados, ficheiro, indent=4, ensure_ascii=False, default=str)
        logging.info(f"[BRONZE] Guardado com sucesso: {caminho_destino.name} ({len(dados)} registos)")
    except OSError as erro:
        logging.error(f"Erro de disco ao gravar '{caminho_destino}': {erro}")

#====================== Executar ===========================

if __name__ == "__main__":
    logging.info("========== INÍCIO DA INGESTÃO BRONZE ==========")

    # 1. Cria data_lake/ e bronze/ automaticamente se não existirem
    PASTA_BRONZE.mkdir(parents=True, exist_ok=True)

    # 2. Extrai as 3 fontes para a memória
    clientes = extrair_csv(PASTA / "dados_origem" / "clientes_crm.csv")
    produtos = extrair_postgres(url_bd)
    pedidos = extrair_api(API_PEDIDOS_URL, API_PEDIDOS_KEY)

    # 3. Travão Tudo-ou-Nada (Atomicidade): só grava se as 3 fontes trouxeram dados
    if clientes and produtos and pedidos:
        guardar_bronze(clientes, PASTA_BRONZE / "bronze_clientes.json")
        guardar_bronze(produtos, PASTA_BRONZE / "bronze_produtos.json")
        guardar_bronze(pedidos, PASTA_BRONZE / "bronze_pedidos.json")
        
        logging.info("========== CAMADA BRONZE CONCLUÍDA COM SUCESSO ==========")
    else:
        logging.error("========== BRONZE ABORTADA: Uma das fontes falhou ou veio vazia ==========")


