import io
import os
import time
import boto3
import numpy as np
import pandas as pd
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq

# ============================================================================
# CONFIGURAÇÕES DE AMBIENTE (AWS S3 E AMAZON RDS POSTGRESQL)
# ============================================================================
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
S3_BUCKET = os.getenv("S3_BUCKET", "seu-bucket-lapd")
RAW_KEY = os.getenv("RAW_KEY", "raw/Crime_Data_from_2020_to_Present.csv")
PROCESSED_PREFIX = os.getenv("PROCESSED_PREFIX", "processed")

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "seu-endpoint.rds.amazonaws.com"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "lapd_datamart"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "sua-senha-segura"),
    "sslmode": "require",  # Exige criptografia SSL/TLS em trânsito
}

MESES_PT = {
    1: "Janeiro", 2: "Fevereiro", 3: "Março", 4: "Abril",
    5: "Maio", 6: "Junho", 7: "Julho", 8: "Agosto",
    9: "Setembro", 10: "Outubro", 11: "Novembro", 12: "Dezembro",
}

DIAS_SEMANA_PT = {
    0: "Segunda-feira", 1: "Terça-feira", 2: "Quarta-feira",
    3: "Quinta-feira", 4: "Sexta-feira", 5: "Sábado", 6: "Domingo",
}


# ============================================================================
# FUNÇÕES AUXILIARES DE BANCO DE DADOS E AMAZON S3
# ============================================================================
def clean_text(series: pd.Series, default: str = "NAO INFORMADO", max_len: int | None = None) -> pd.Series:
    """Padroniza strings removendo espaços múltiplos, quebras de linha e tabulações."""
    cleaned = (
        series.fillna(default)
        .astype(str)
        .str.replace(r"[\t\r\n]+", " ", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )
    cleaned = cleaned.replace({"": default, "nan": default, "None": default})
    if max_len is not None:
        cleaned = cleaned.str.slice(0, max_len)
    return cleaned


def bulk_load_postgres(conn, df_table: pd.DataFrame, table_name: str, columns: list[str]) -> None:
    """Executa carga em lote de alta vazão via protocolo nativo COPY FROM STDIN."""
    buffer = io.StringIO()
    df_table[columns].to_csv(buffer, index=False, header=False, sep="\t", na_rep="\\N")
    buffer.seek(0)

    with conn.cursor() as cur:
        sql_copy = (
            f"COPY {table_name} ({', '.join(columns)}) "
            f"FROM STDIN WITH (FORMAT CSV, DELIMITER E'\\t', NULL '\\N')"
        )
        cur.copy_expert(sql_copy, buffer)
    conn.commit()


def fetch_dimension_keys(conn, query: str) -> pd.DataFrame:
    """Lê as chaves substitutas (sk_*) geradas pelo PostgreSQL para resolução das FKs."""
    with conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()
        col_names = [desc[0] for desc in cur.description]
    return pd.DataFrame(rows, columns=col_names)


def save_parquet_to_s3(s3_client, df_table: pd.DataFrame, bucket: str, key: str) -> None:
    """Converte o DataFrame para Apache Parquet (compressão Snappy) e envia ao S3."""
    table = pa.Table.from_pandas(df_table, preserve_index=False)
    out_buffer = io.BytesIO()
    pq.write_table(table, out_buffer, compression="snappy")
    out_buffer.seek(0)
    s3_client.put_object(Bucket=bucket, Key=key, Body=out_buffer.getvalue())


# ============================================================================
# ETAPA 1: EXTRAÇÃO EM FLUXO DO AMAZON S3
# ============================================================================
def extract_from_s3(s3_client, bucket: str, key: str) -> pd.DataFrame:
    print(f"[1/4] Lendo arquivo bruto s3://{bucket}/{key}...")
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    df = pd.read_csv(io.BytesIO(obj["Body"].read()), encoding="utf-8", low_memory=False)
    print(f"      Registros extraídos: {len(df):,} | Colunas: {len(df.columns)}")
    return df


# ============================================================================
# ETAPA 2: TRANSFORMAÇÃO E SANEAMENTO VETORIZADO
# ============================================================================
def transform_data(df: pd.DataFrame) -> pd.DataFrame:
    print("[2/4] Aplicando regras de saneamento e modelagem dimensional...")

    # Garante unicidade pela chave natural do boletim (DR_NO)
    df["dr_no"] = clean_text(df["DR_NO"], default="0", max_len=20)
    df = df.drop_duplicates(subset=["dr_no"]).copy()

    # Descarta colunas secundárias redundantes
    df.drop(columns=["Crm Cd 1", "Crm Cd 2", "Crm Cd 3", "Crm Cd 4"], errors="ignore", inplace=True)

    # --- Atributos Temporais ---
    dt_occ = pd.to_datetime(df["DATE OCC"], format="mixed")
    dt_rptd = pd.to_datetime(df["Date Rptd"], format="mixed")

    df["data_ocorrencia"] = dt_occ.dt.date
    df["data_registro"] = dt_rptd.dt.date
    df["dias_ate_registro"] = np.maximum(0, (dt_rptd.dt.normalize() - dt_occ.dt.normalize()).dt.days).astype(int)

    hora_str = df["TIME OCC"].fillna(0).astype(int).astype(str).str.zfill(4)
    df["hora_ocorrencia"] = hora_str.str[:2].astype(int).clip(0, 23)
    df["turno_dia"] = np.select(
        [
            df["hora_ocorrencia"].between(0, 5),
            df["hora_ocorrencia"].between(6, 11),
            df["hora_ocorrencia"].between(12, 17),
        ],
        ["Madrugada", "Manhã", "Tarde"],
        default="Noite",
    )
    df["ano"] = dt_occ.dt.year.astype(int)
    df["mes"] = dt_occ.dt.month.astype(int)
    df["nome_mes"] = df["mes"].map(MESES_PT)
    df["trimestre"] = dt_occ.dt.quarter.astype(int)
    dow = dt_occ.dt.dayofweek
    df["dia_semana"] = dow.map(DIAS_SEMANA_PT)
    df["fim_de_semana"] = dow.isin([5, 6])

    # --- Atributos de Localização ---
    df["area_codigo"] = df["AREA"].fillna(0).astype(int)
    df["area_nome"] = clean_text(df["AREA NAME"], max_len=50)
    df["distrito_reporte"] = (
        df["Rpt Dist No"].fillna(0).astype(int).astype(str).str.slice(0, 10)
    )
    df["premissa_codigo"] = df["Premis Cd"].fillna(0).astype(int)
    df["premissa_descricao"] = clean_text(df["Premis Desc"], max_len=120)
    df["endereco_quarteirao"] = clean_text(df["LOCATION"], max_len=150)
    df["rua_cruzamento"] = clean_text(df["Cross Street"], max_len=150)

    df["latitude"] = pd.to_numeric(df["LAT"], errors="coerce").fillna(0.0).round(6)
    df["longitude"] = pd.to_numeric(df["LON"], errors="coerce").fillna(0.0).round(6)
    df["coordenada_valida"] = (df["latitude"] != 0.0) & (df["longitude"] != 0.0)

    # --- Atributos de Crime ---
    df["crime_codigo"] = df["Crm Cd"].fillna(0).astype(int)
    df["crime_descricao"] = clean_text(df["Crm Cd Desc"], max_len=150)
    gravidade = pd.to_numeric(df["Part 1-2"], errors="coerce").fillna(2).astype(int)
    df["gravidade_parte"] = np.where(gravidade.isin([1, 2]), gravidade, 2)

    df["arma_codigo"] = df["Weapon Used Cd"].fillna(0).astype(int)
    df["arma_descricao"] = clean_text(df["Weapon Desc"], default="SEM ARMA / NAO INFORMADO", max_len=120)
    df["status_codigo"] = clean_text(df["Status"], default="NI", max_len=10)
    df["status_descricao"] = clean_text(df["Status Desc"], max_len=80)
    df["mocodes"] = clean_text(df["Mocodes"], max_len=150)

    # --- Atributos de Vítima ---
    idade_raw = pd.to_numeric(df["Vict Age"], errors="coerce").fillna(0).astype(int)
    df["idade"] = np.where(idade_raw.between(0, 120), idade_raw, 0)
    df["faixa_etaria"] = np.select(
        [
            df["idade"].between(1, 17),
            df["idade"].between(18, 29),
            df["idade"].between(30, 59),
            df["idade"] >= 60,
        ],
        ["Criança/Adolescente", "Jovem", "Adulto", "Idoso"],
        default="Não Informado",
    )
    sexo_clean = clean_text(df["Vict Sex"], default="X", max_len=1).str.upper()
    df["sexo"] = np.where(sexo_clean.isin(["M", "F", "X"]), sexo_clean, "X")
    df["descendencia"] = clean_text(df["Vict Descent"], default="X", max_len=50)

    df["qtd_ocorrencias"] = 1
    return df


# ============================================================================
# ETAPA 3 E 4: CARGA NO RDS POSTGRESQL E EXPORTAÇÃO PARQUET NO S3
# ============================================================================
def load_and_export(df: pd.DataFrame, s3_client) -> None:
    print("[3/4] Conectando ao Amazon RDS PostgreSQL (SSL/TLS) e iniciando carga...")
    conn = psycopg2.connect(**DB_CONFIG)

    cols_tempo = [
        "data_ocorrencia", "hora_ocorrencia", "turno_dia", "ano",
        "mes", "nome_mes", "trimestre", "dia_semana", "fim_de_semana",
    ]
    cols_localizacao = [
        "area_codigo", "area_nome", "distrito_reporte", "premissa_codigo",
        "premissa_descricao", "endereco_quarteirao", "rua_cruzamento",
        "latitude", "longitude", "coordenada_valida",
    ]
    cols_crime = [
        "crime_codigo", "crime_descricao", "gravidade_parte", "arma_codigo",
        "arma_descricao", "status_codigo", "status_descricao", "mocodes",
    ]
    cols_vitima = ["idade", "faixa_etaria", "sexo", "descendencia"]
    cols_fato = [
        "fk_tempo", "fk_localizacao", "fk_crime", "fk_vitima",
        "dr_no", "data_registro", "qtd_ocorrencias", "dias_ate_registro",
    ]

    try:
        # Garante idempotência reiniciando tabelas e sequências IDENTITY
        with conn.cursor() as cur:
            cur.execute(
                "TRUNCATE TABLE fato_ocorrencias, dim_tempo, dim_localizacao, "
                "dim_crime, dim_vitima RESTART IDENTITY CASCADE;"
            )
        conn.commit()

        # 1. Deduplicação e carga das 4 dimensões
        dim_tempo_df = df[cols_tempo].drop_duplicates().reset_index(drop=True)
        bulk_load_postgres(conn, dim_tempo_df, "dim_tempo", cols_tempo)
        print(f"      dim_tempo carregada: {len(dim_tempo_df):,} registros")

        dim_loc_df = df[cols_localizacao].drop_duplicates().reset_index(drop=True)
        bulk_load_postgres(conn, dim_loc_df, "dim_localizacao", cols_localizacao)
        print(f"      dim_localizacao carregada: {len(dim_loc_df):,} registros")

        dim_crime_df = df[cols_crime].drop_duplicates().reset_index(drop=True)
        bulk_load_postgres(conn, dim_crime_df, "dim_crime", cols_crime)
        print(f"      dim_crime carregada: {len(dim_crime_df):,} registros")

        dim_vitima_df = df[cols_vitima].drop_duplicates().reset_index(drop=True)
        bulk_load_postgres(conn, dim_vitima_df, "dim_vitima", cols_vitima)
        print(f"      dim_vitima carregada: {len(dim_vitima_df):,} registros")

        # 2. Recupera chaves substitutas (sk_*) geradas pelo PostgreSQL
        db_tempo = fetch_dimension_keys(conn, f"SELECT sk_tempo, {', '.join(cols_tempo)} FROM dim_tempo")
        db_loc = fetch_dimension_keys(conn, f"SELECT sk_localizacao, {', '.join(cols_localizacao)} FROM dim_localizacao")
        db_crime = fetch_dimension_keys(conn, f"SELECT sk_crime, {', '.join(cols_crime)} FROM dim_crime")
        db_vitima = fetch_dimension_keys(conn, f"SELECT sk_vitima, {', '.join(cols_vitima)} FROM dim_vitima")

        # Converte NUMERIC(9,6) retornado como Decimal para float antes do merge
        db_loc["latitude"] = db_loc["latitude"].astype(float).round(6)
        db_loc["longitude"] = db_loc["longitude"].astype(float).round(6)

        # 3. Junções internas para resolver as chaves estrangeiras da tabela fato
        df_fato = (
            df.merge(db_tempo, on=cols_tempo, how="inner")
            .merge(db_loc, on=cols_localizacao, how="inner")
            .merge(db_crime, on=cols_crime, how="inner")
            .merge(db_vitima, on=cols_vitima, how="inner")
        )

        df_fato = df_fato.rename(
            columns={
                "sk_tempo": "fk_tempo",
                "sk_localizacao": "fk_localizacao",
                "sk_crime": "fk_crime",
                "sk_vitima": "fk_vitima",
            }
        )

        if len(df_fato) != len(df):
            raise ValueError(
                f"Falha de integridade referencial: esperado {len(df)}, resolvido {len(df_fato)}"
            )

        # 4. Bulk load da tabela fato
        bulk_load_postgres(conn, df_fato, "fato_ocorrencias", cols_fato)
        print(f"      fato_ocorrencias carregada: {len(df_fato):,} registros (0 chaves órfãs)")

        # 5. Exportação das 5 tabelas curadas para Apache Parquet no Amazon S3 (/processed)
        print(f"[4/4] Persistindo tabelas em formato Apache Parquet em s3://{S3_BUCKET}/{PROCESSED_PREFIX}/...")
        df_fato_parquet = df_fato[cols_fato].copy()
        df_fato_parquet.insert(0, "sk_ocorrencia", np.arange(1, len(df_fato_parquet) + 1, dtype=np.int64))

        tabelas_parquet = {
            "dim_tempo.parquet": db_tempo,
            "dim_localizacao.parquet": db_loc,
            "dim_crime.parquet": db_crime,
            "dim_vitima.parquet": db_vitima,
            "fato_ocorrencias.parquet": df_fato_parquet,
        }

        for filename, table_df in tabelas_parquet.items():
            s3_key = f"{PROCESSED_PREFIX}/{filename}"
            save_parquet_to_s3(s3_client, table_df, S3_BUCKET, s3_key)
            print(f"      Salvo: s3://{S3_BUCKET}/{s3_key} ({len(table_df):,} linhas)")

    finally:
        conn.close()


# ============================================================================
# PONTO DE ENTRADA DO PIPELINE
# ============================================================================
def main() -> None:
    inicio = time.time()
    s3_client = boto3.client("s3", region_name=AWS_REGION)

    df_raw = extract_from_s3(s3_client, S3_BUCKET, RAW_KEY)
    df_clean = transform_data(df_raw)
    load_and_export(df_clean, s3_client)

    duracao = time.time() - inicio
    print(f"Pipeline concluído com sucesso em {duracao:.2f} segundos.")


if __name__ == "__main__":
    main()
