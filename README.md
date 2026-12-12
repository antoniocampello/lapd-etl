# LAPD Crime Data Mart (AWS S3 + RDS PostgreSQL + Python)

Pipeline de engenharia de dados de ponta a ponta que transforma o conjunto público **Crime Data from 2020 to Present** do Departamento de Polícia de Los Angeles (LAPD) — com **1.004.894 boletins de ocorrência** e **28 colunas** — em um **Data Mart multidimensional em esquema estrela (Star Schema)** hospedado na AWS.

---

## Arquitetura da Solução

```text
+-----------------------+       +-------------------------------+
| LA Open Data Portal   |       |   Amazon S3 (Data Lake)       |
| CSV Bruto (28 cols)   | ----> |   └── /raw (CSV imutável)     |
+-----------------------+       +---------------+---------------+
                                                |
                                                | Extração em fluxo (boto3)
                                                v
+-----------------------+       +-------------------------------+
| Amazon RDS PostgreSQL | <---- |   Pipeline ETL (Python 3.13)  |
| Banco: lapd_datamart  |  COPY |   pandas • numpy • psycopg2   |
| (Star Schema + SSL)   |       +---------------+---------------+
+-----------+-----------+                       |
            |                                   | Exportação colunar (pyarrow)
            v                                   v
+-----------------------+       +-------------------------------+
| DBeaver / Camada BI   |       |   Amazon S3 (Data Lake)       |
| Consultas OLAP (SQL)  |       |   └── /processed (.parquet)   |
+-----------------------+       +-------------------------------+
```
---

## Pré-requisitos

* **Python 3.10+** (testado em Ubuntu Linux com Python 3.13)
* **Conta AWS** com acesso ao **Amazon S3** e **Amazon RDS** (região `us-east-1`)
* **Credenciais AWS** configuradas localmente (`aws configure`) com permissão de leitura e escrita no bucket S3
* **Instância PostgreSQL** no Amazon RDS com conexão liberada na porta `5432` e `SSL/TLS` habilitado
* **Dataset original:** Baixe o arquivo CSV em [Los Angeles Open Data Portal](https://data.lacity.org/Public-Safety/Crime-Data-from-2020-to-Present/2nrs-mtv8) e envie para o prefixo `raw/` do seu bucket S3.

---

## Instalação e Configuração

### 1. Clonar o repositório e instalar dependências
```bash
git clone https://github.com/antoniocampello/lapd-elt.git
cd lapd-elt

python3 -m venv .venv
source .venv/bin/activate
pip install pandas numpy boto3 psycopg2-binary pyarrow
```

### 2. Criar o Esquema no Amazon RDS PostgreSQL
Conecte-se ao banco `lapd_datamart` (via DBeaver ou `psql` com SSL ativado) e execute o DDL abaixo para criar as tabelas, restrições e índices:

<details>
<summary><strong>Clique para expandir o script SQL (DDL)</strong></summary>

```sql
CREATE TABLE dim_tempo (
    sk_tempo INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    data_ocorrencia DATE NOT NULL,
    hora_ocorrencia SMALLINT NOT NULL CHECK (hora_ocorrencia BETWEEN 0 AND 23),
    turno_dia VARCHAR(20) NOT NULL,
    ano SMALLINT NOT NULL,
    mes SMALLINT NOT NULL CHECK (mes BETWEEN 1 AND 12),
    nome_mes VARCHAR(20) NOT NULL,
    trimestre SMALLINT NOT NULL CHECK (trimestre BETWEEN 1 AND 4),
    dia_semana VARCHAR(20) NOT NULL,
    fim_de_semana BOOLEAN NOT NULL
);

CREATE TABLE dim_localizacao (
    sk_localizacao INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    area_codigo SMALLINT NOT NULL,
    area_nome VARCHAR(50) NOT NULL,
    distrito_reporte VARCHAR(10) NOT NULL,
    premissa_codigo INT NOT NULL,
    premissa_descricao VARCHAR(120) NOT NULL,
    endereco_quarteirao VARCHAR(150) NOT NULL,
    rua_cruzamento VARCHAR(150) NOT NULL,
    latitude NUMERIC(9,6) NOT NULL,
    longitude NUMERIC(9,6) NOT NULL,
    coordenada_valida BOOLEAN NOT NULL
);

CREATE TABLE dim_crime (
    sk_crime INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    crime_codigo INT NOT NULL,
    crime_descricao VARCHAR(150) NOT NULL,
    gravidade_parte SMALLINT NOT NULL CHECK (gravidade_parte IN (1, 2)),
    arma_codigo INT NOT NULL,
    arma_descricao VARCHAR(120) NOT NULL,
    status_codigo VARCHAR(10) NOT NULL,
    status_descricao VARCHAR(80) NOT NULL,
    mocodes VARCHAR(150) NOT NULL
);

CREATE TABLE dim_vitima (
    sk_vitima INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    idade SMALLINT NOT NULL CHECK (idade BETWEEN 0 AND 120),
    faixa_etaria VARCHAR(30) NOT NULL,
    sexo CHAR(1) NOT NULL,
    descendencia VARCHAR(50) NOT NULL
);

CREATE TABLE fato_ocorrencias (
    sk_ocorrencia BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    fk_tempo INT NOT NULL REFERENCES dim_tempo(sk_tempo),
    fk_localizacao INT NOT NULL REFERENCES dim_localizacao(sk_localizacao),
    fk_crime INT NOT NULL REFERENCES dim_crime(sk_crime),
    fk_vitima INT NOT NULL REFERENCES dim_vitima(sk_vitima),
    dr_no VARCHAR(20) NOT NULL UNIQUE,
    data_registro DATE NOT NULL,
    qtd_ocorrencias INT NOT NULL DEFAULT 1,
    dias_ate_registro INT NOT NULL CHECK (dias_ate_registro >= 0)
);

CREATE INDEX idx_fato_tempo ON fato_ocorrencias(fk_tempo);
CREATE INDEX idx_fato_localizacao ON fato_ocorrencias(fk_localizacao);
CREATE INDEX idx_fato_crime ON fato_ocorrencias(fk_crime);
CREATE INDEX idx_fato_vitima ON fato_ocorrencias(fk_vitima);
```

</details>

### 3. Configurar Variáveis de Ambiente e Executar o ETL
Exporte os parâmetros de conexão no terminal e execute o script Python:

```bash
export AWS_REGION="us-east-1"
export S3_BUCKET="seu-bucket-lapd"
export RAW_KEY="raw/Crime_Data_from_2020_to_Present.csv"
export PROCESSED_PREFIX="processed"

export DB_HOST="seu-endpoint.rds.amazonaws.com"
export DB_PORT="5432"
export DB_NAME="lapd_datamart"
export DB_USER="postgres"
export DB_PASSWORD="sua-senha-segura"

python3 etl-lapd.py
```

---

## Resultados da Execução

| Tabela | Registros Carregados | Tamanho Parquet (S3) | Integridade Referencial |
| :--- | :---: | :---: | :---: |
| `fato_ocorrencias` | 1.004.894 | 19,3 MB | 0 chaves órfãs |
| `dim_localizacao` | 428.705 | 8,3 MB | Validada |
| `dim_crime` | 382.792 | 8,1 MB | Validada |
| `dim_tempo` | 43.773 | 440,9 KB | Validada |
| `dim_vitima` | 2.862 | 25,3 KB | Validada |

---

## Exemplos de Consultas Analíticas

<details>
<summary><strong>1. Latência média e mediana de registro por divisão policial</strong></summary>

```sql
SELECT
    l.area_codigo AS codigo_area,
    l.area_nome AS divisao_policial,
    COUNT(f.sk_ocorrencia) AS total_boletins,
    ROUND(AVG(f.dias_ate_registro), 2) AS media_dias_ate_registro,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.dias_ate_registro) AS mediana_dias,
    MAX(f.dias_ate_registro) AS maximo_dias_atraso
FROM fato_ocorrencias f
JOIN dim_localizacao l ON f.fk_localizacao = l.sk_localizacao
GROUP BY l.area_codigo, l.area_nome
ORDER BY media_dias_ate_registro DESC;
```

</details>

<details>
<summary><strong>2. Distribuição de ocorrências e crimes graves por turno e tipo de dia</strong></summary>

```sql
SELECT
    t.turno_dia AS turno,
    CASE WHEN t.fim_de_semana THEN 'Fim de Semana' ELSE 'Dia Útil' END AS tipo_dia,
    COUNT(f.sk_ocorrencia) AS total_ocorrencias,
    SUM(CASE WHEN c.gravidade_parte = 1 THEN 1 ELSE 0 END) AS total_part1,
    ROUND(AVG(f.dias_ate_registro), 2) AS media_dias_registro
FROM fato_ocorrencias f
JOIN dim_tempo t ON f.fk_tempo = t.sk_tempo
JOIN dim_crime c ON f.fk_crime = c.sk_crime
GROUP BY t.turno_dia, t.fim_de_semana
ORDER BY total_ocorrencias DESC;
```

</details>
