# KwanzaTech — Pipeline de Engenharia de Dados (Arquitetura Medalhão)

![Python](https://img.shields.io/badge/Python-3.10%2B-blue)
![Pandas](https://img.shields.io/badge/Pandas-Data%20Transformation-150458)
![Parquet](https://img.shields.io/badge/Apache%20Parquet-Columnar%20Storage-40A0D8)
![Architecture](<https://img.shields.io/badge/Arquitetura-Medalh%C3%A3o%20(Bronze%20%7C%20Silver%20%7C%20Gold)-DAA520>)

Pipeline completo (_End-to-End_) de Engenharia de Dados desenvolvido em Python para o cenário de e-commerce da **KwanzaTech**, implementando a **Arquitetura Medalhão (Bronze → Silver → Gold)**.

O projeto ingere dados brutos heterogéneos (CSV de CRM/Catálogo e payloads JSON aninhados de API), aplica regras rigorosas de **Data Quality, Quarentena e Integridade Referencial**, e modela uma Camada Gold multi-consumidor pronta para **Power BI (Star Schema), Direção Executiva (Data Mart), Agentes de IA / LLMs (OBT) e Machine Learning (Feature Table RFM)**.

---

## Fluxo Arquitetural do Pipeline

```mermaid
flowchart LR
    subgraph Origem["Fontes Brutas"]
        A1[CRM Clientes .csv]
        A2[Catálogo Produtos .csv]
        A3[API Pedidos .json]
    end

    subgraph Bronze["Camada Bronze"]
        B[Ingestão Imutável + Metadados de Auditoria]
    end

    subgraph Silver["Camada Silver"]
        S1[Limpeza, Flattening JSON & Tipagem .parquet]
        Q[Quarentena + Motivo de Rejeição]
    end

    subgraph Gold["Camada Gold (Fonte Única da Verdade)"]
        G1[Star Schema: Fato + 3 Dimensões -> Power BI]
        G2[Data Mart Financeiro Mensal -> Executivo]
        G3[One Big Table - OBT -> Agentes de IA / EDA]
        G4[Feature Table RFM sem PII -> Machine Learning]
    end

    Origem --> Bronze
    Bronze --> S1
    S1 -.->|Registos inválidos / órfãos| Q
    S1 -->|Dados validados| Gold
```

---

## Detalhes das Camadas e Decisões de Engenharia

### 1. Camada Bronze (`01_ingestao_bronze.py`) — Memória Bruta e Rastreabilidade

- Captura fiel dos dados de origem (`dados_origem/`) sem alterar nem descartar registos.
- Enriquecimento com colunas técnicas de linhagem (`_fonte` e `_ingerido_em`).

### 2. Camada Silver (`02_transformacao_silver.py`) — Qualidade, Tipagem e Quarentena

- **Flattening de JSON Aninhado:** Normalização de estruturas hierárquicas da API (`cliente`, `item`, `pagamento`) via `pd.json_normalize`.
- **Higienização e Desduplicação:** Tratamento de nulos disfarçados (`"N/A"`, `"null"`, vazios), padronização de chaves primárias/estrangeiras e retenção determinística do estado mais recente de cada registo.
- **Isolamento em Quarentena (Zero Perda Silenciosa):** Registos com falhas críticas ou que violam a **integridade referencial** (ex.: pedidos órfãos cujo cliente ou produto não consta aprovado na Silver) não são apagados com `.dropna()`; são isolados em `data_lake/quarentena/` com a coluna `_motivo_rejeicao`.
- **Reconciliação nos Logs:** Prestação de contas automática (`Entrada - Duplicados - Quarentena = Aprovados`) e persistência tipada em **Parquet**.

### 3. Camada Gold (`03_modelacao_gold.py`) — Modelagem Orientada ao Consumo

- **Fonte Única da Verdade (_Single Source of Truth_):** A matemática financeira oficial (`valor_bruto`, `valor_desconto`, `receita_liquida`, `custo_total`, `lucro_bruto`) é calculada **uma única vez** na Tabela Fato e herdada pelos restantes entregáveis, evitando divergências de KPIs entre relatórios.
- **Defesa de Cardinalidade:** Todos os cruzamentos utilizam travas explícitas (`validate="many_to_one"` e `validate="one_to_one"`) para impedir multiplicação acidental de linhas.
- **Reconciliação Financeira Global:** Validação automática no log comprovando que a receita líquida concluída coincide entre a Fato (BI), a OBT (IA) e o Data Mart (Executivo).

---

## Os 7 Entregáveis da Camada Gold

| Modelo                  | Ficheiros `.parquet` Gerados                                                               | Granularidade                                           | Consumidor / Caso de Uso                                                                                                                                                          |
| :---------------------- | :----------------------------------------------------------------------------------------- | :------------------------------------------------------ | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Star Schema**         | `gold_fato_pedidos`<br>`gold_dim_clientes`<br>`gold_dim_produtos`<br>`gold_dim_calendario` | 1 linha por pedido (Fato) / Entidade ou Dia (Dimensões) | **Power BI / Tableau:** Relacionamentos `1:*` performáticos, compressão colunar e inteligência temporal contínua.                                                                 |
| **Data Mart Executivo** | `gold_dm_financeiro_mensal`                                                                | 1 linha por mês (`ano_mes`)                             | **Diretoria / Finanças:** KPIs mensais de vendas concluídas, ticket médio e margem bruta (%).                                                                                     |
| **One Big Table (OBT)** | `gold_obt_vendas`                                                                          | 1 linha por pedido (desnormalizada)                     | **Agentes de IA (Text-to-SQL) & EDA:** Tabela autossuficiente que dispensa `JOINs` complexos por parte de LLMs.                                                                   |
| **Feature Table (ML)**  | `gold_ml_features_clientes`                                                                | 1 linha por cliente único                               | **Machine Learning (Churn, LTV, RFM):** Matriz comportamental com tratamento semântico de inativos (`recencia_dias = -1`), taxa de cancelamento e **Zero PII** (sem nome/e-mail). |

---

## Estrutura do Repositório

```text
KwanzaTech/
├── projeto_medalha/
│   ├── dados_origem/                 # Fontes brutas simuladas (CRM, Catálogo, API Pedidos)
│   ├── data_lake/                    # Gerado localmente pela execução do pipeline (ignorado no Git)
│   │   ├── bronze/
│   │   ├── silver/
│   │   ├── quarentena/
│   │   └── gold/
│   ├── 01_ingestao_bronze.py         # Pipeline Camada Bronze
│   ├── 02_transformacao_silver.py    # Pipeline Camada Silver & Quarentena
│   ├── 03_modelacao_gold.py          # Pipeline Camada Gold (Star Schema, Data Mart, OBT, ML)
│   └── laboratorio_silver.ipynb      # Notebook de exploração e validação
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Como Executar o Projeto Localmente

1. **Clonar o repositório e aceder à pasta:**

   ```bash
   git clone [https://github.com/maurobaptista/KwanzaTech.git](https://github.com/maurobaptista/KwanzaTech.git)
   cd KwanzaTech
   ```

2. **Criar e ativar o ambiente virtual:**

   ```bash
   python -m venv .venv
   # Windows (Git Bash):
   source .venv/Scripts/activate
   # Linux / macOS:
   source .venv/bin/activate
   ```

3. **Instalar as dependências:**

   ```bash
   pip install -r requirements.txt
   ```

4. **Executar as camadas em sequência:**

   ```bash
   python projeto_medalha/01_ingestao_bronze.py
   python projeto_medalha/02_transformacao_silver.py
   python projeto_medalha/03_modelacao_gold.py
   ```

5. **Conferir os logs de auditoria:**
   Verifique o ficheiro `projeto_medalha/pipeline_medalha.log` gerado localmente para acompanhar as métricas de reconciliação de cada camada.

---

## Autor

**Mauro Gamboa Baptista**  
Projeto desenvolvido para portefólio de Engenharia de Dados & Analytics.
