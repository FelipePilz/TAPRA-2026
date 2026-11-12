
import logging
import os
import json
import base64

from datetime import datetime, timezone, date
from decimal import Decimal

import azure.functions as func
import pyodbc

from azure.storage.filedatalake import DataLakeServiceClient
from azure.core.exceptions import ResourceExistsError


app = func.FunctionApp()


# =====================================================
# CONVERSÃO DE TIPOS PARA JSON
# =====================================================

def json_serializer(value):

    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, Decimal):
        return str(value)

    if isinstance(value, bytes):
        return base64.b64encode(value).decode("utf-8")

    return str(value)


# =====================================================
# EXTRAÇÃO E ARMAZENAMENTO NO DATA LAKE
# =====================================================

def extract_table(table_name: str, entity_name: str = None) -> None:

    logging.info(f"Iniciando extração da tabela itsm.{table_name}")

    sql_server = os.getenv("HOST")
    sql_database = os.getenv("DATABASE")
    sql_user = os.getenv("USER")
    sql_pass = os.getenv("PASSWORD")

    adls_connection_string = os.getenv("ADLS_CONNECTION_STRING")

    if not all([
        sql_server,
        sql_database,
        sql_user,
        sql_pass,
        adls_connection_string
    ]):
        raise ValueError(
            "Uma ou mais variáveis de conexão não foram configuradas."
        )

    entity_name = entity_name or table_name

    extraction_date = datetime.now(timezone.utc)

    year = extraction_date.strftime("%Y")
    month = extraction_date.strftime("%m")
    day = extraction_date.strftime("%d")

    timestamp = extraction_date.strftime("%Y%m%dT%H%M%SZ")

    directory_path = (
        f"itsm/{entity_name}/"
        f"ano={year}/"
        f"mes={month}/"
        f"dia={day}"
    )

    file_name = f"{entity_name}_{timestamp}.json"

    file_path = f"{directory_path}/{file_name}"

    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={sql_server};"
        f"DATABASE={sql_database};"
        f"UID={sql_user};"
        f"PWD={sql_pass};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=30;"
    )

    service_client = None

    try:

        # -------------------------------------------------
        # EXTRAÇÃO SQL SERVER
        # -------------------------------------------------

        with pyodbc.connect(conn_str) as conn:

            cursor = conn.cursor()

            query = f"SELECT * FROM itsm.{table_name}"

            cursor.execute(query)

            columns = [
                column[0]
                for column in cursor.description
            ]

            rows = cursor.fetchall()

            data = [
                dict(zip(columns, row))
                for row in rows
            ]

        logging.info(
            f"Tabela itsm.{table_name}: "
            f"{len(data)} registros encontrados."
        )

        # -------------------------------------------------
        # CONVERSÃO PARA JSON
        # -------------------------------------------------

        json_data = json.dumps(
            data,
            default=json_serializer,
            ensure_ascii=False,
            indent=4
        )

        payload = json_data.encode("utf-8")

        # -------------------------------------------------
        # CONEXÃO COM DATA LAKE
        # -------------------------------------------------

        service_client = DataLakeServiceClient.from_connection_string(
            adls_connection_string
        )

        file_system_client = service_client.get_file_system_client(
            file_system="bronze"
        )

        # -------------------------------------------------
        # CRIAÇÃO DAS PASTAS
        # -------------------------------------------------

        current_path = ""

        for directory in directory_path.split("/"):

            current_path = (
                f"{current_path}/{directory}"
                if current_path
                else directory
            )

            directory_client = (
                file_system_client.get_directory_client(current_path)
            )

            try:
                directory_client.create_directory()

            except ResourceExistsError:
                pass

        # -------------------------------------------------
        # ENVIO DO ARQUIVO JSON
        # -------------------------------------------------

        file_client = file_system_client.get_file_client(file_path)

        file_client.create_file()

        file_client.append_data(
            data=payload,
            offset=0,
            length=len(payload)
        )

        file_client.flush_data(len(payload))

        logging.info(
            f"Extração concluída com sucesso: {file_path}"
        )

        logging.info(
            f"Total de registros armazenados: {len(data)}"
        )

    except Exception:

        logging.exception(
            f"Erro durante a extração da tabela itsm.{table_name}"
        )

        raise

    finally:

        if service_client:
            service_client.close()


# =====================================================
# CARGA NO BANCO DE DADOS DE DESTINO
# =====================================================

# Ordem respeita as dependências (pais antes dos filhos):
# (tabela_destino, entidade_no_datalake, chave_primaria)
LOAD_ORDER = [
    # Nível 1 - sem dependências
    ("categoria",                 "categoria",                 "id_categoria"),
    ("fila",                      "fila",                      "id_fila"),
    ("sla",                       "sla",                       "id_sla"),
    ("cliente_organizacao",       "cliente_organizacao",       "id_cliente_organizacao"),
    # Nível 2
    ("analista",                  "analista",                  "id_analista"),              # -> fila
    ("solicitante",               "solicitante",               "id_solicitante"),           # -> cliente_organizacao
    # Nível 3
    ("chamado",                   "chamados",                  "id_chamado"),               # -> analista, solicitante, categoria, cliente_organizacao, fila
    # Nível 4
    ("chamado_sla",               "chamado_sla",               "id_chamado_sla"),           # -> chamado, sla
    ("chamado_status_historico",  "chamado_status_historico",  "id_chamado_status_historico"),  # -> chamado, analista, fila
    ("csat_avaliacao",            "csat_avaliacao",            "id_csat_avaliacao"),        # -> chamado, analista
]

BATCH_SIZE = 5000


def get_latest_json_path(file_system_client, entity_name: str) -> str:
    """Retorna o caminho do JSON mais recente da entidade na camada bronze."""

    paths = file_system_client.get_paths(
        path=f"itsm/{entity_name}",
        recursive=True
    )

    files = [
        p.name for p in paths
        if not p.is_directory and p.name.endswith(".json")
    ]

    if not files:
        raise FileNotFoundError(
            f"Nenhum arquivo encontrado em bronze/itsm/{entity_name}"
        )

    # O nome contém o timestamp (entidade_YYYYMMDDTHHMMSSZ.json),
    # então a ordenação lexicográfica do nome do arquivo funciona.
    return max(files, key=lambda name: name.rsplit("/", 1)[-1])


def upsert_table(cursor, table_name: str, pk: str, records: list) -> None:
    """Carrega os registros numa tabela temporária e faz MERGE na tabela destino."""

    stg = f"#stg_{table_name}"

    # Colunas reais da tabela de destino (garante compatibilidade com o JSON)
    cursor.execute(f"SELECT TOP 0 * FROM dbo.{table_name}")
    columns = [c[0] for c in cursor.description]

    # Staging com a mesma estrutura da tabela destino
    cursor.execute(f"IF OBJECT_ID('tempdb..{stg}') IS NOT NULL DROP TABLE {stg}")
    cursor.execute(f"SELECT TOP 0 * INTO {stg} FROM dbo.{table_name}")

    col_list = ", ".join(f"[{c}]" for c in columns)
    placeholders = ", ".join("?" for _ in columns)

    insert_sql = f"INSERT INTO {stg} ({col_list}) VALUES ({placeholders})"

    cursor.fast_executemany = True

    for i in range(0, len(records), BATCH_SIZE):
        batch = records[i:i + BATCH_SIZE]
        rows = [[r.get(c) for c in columns] for r in batch]
        cursor.executemany(insert_sql, rows)

    update_cols = [c for c in columns if c != pk]

    update_set = ", ".join(f"tgt.[{c}] = src.[{c}]" for c in update_cols)
    insert_values = ", ".join(f"src.[{c}]" for c in columns)

    merge_sql = f"""
        MERGE dbo.{table_name} AS tgt
        USING {stg} AS src
            ON tgt.[{pk}] = src.[{pk}]
        WHEN MATCHED THEN
            UPDATE SET {update_set}
        WHEN NOT MATCHED BY TARGET THEN
            INSERT ({col_list}) VALUES ({insert_values});
    """

    cursor.execute(merge_sql)

    cursor.execute(f"DROP TABLE {stg}")


def load_destination_database() -> None:
    """Lê os JSONs mais recentes do Data Lake e popula o banco destino."""

    logging.info("Iniciando carga no banco de dados de destino.")

    dest_server = os.getenv("DEST_SQL_SERVER")
    dest_database = os.getenv("DEST_SQL_DATABASE")
    dest_user = os.getenv("DEST_SQL_USER")
    dest_pass = os.getenv("DEST_SQL_PASSWORD")

    adls_connection_string = os.getenv("ADLS_CONNECTION_STRING")

    if not all([
        dest_server,
        dest_database,
        dest_user,
        dest_pass,
        adls_connection_string
    ]):
        raise ValueError(
            "Variáveis de conexão do destino (DEST_SQL_*) "
            "ou ADLS_CONNECTION_STRING não configuradas."
        )

    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={dest_server};"
        f"DATABASE={dest_database};"
        f"UID={dest_user};"
        f"PWD={dest_pass};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=30;"
    )

    service_client = None
    conn = None

    try:

        service_client = DataLakeServiceClient.from_connection_string(
            adls_connection_string
        )

        file_system_client = service_client.get_file_system_client(
            file_system="bronze"
        )

        # -------------------------------------------------
        # LEITURA DE TODOS OS ARQUIVOS ANTES DE ABRIR A
        # TRANSAÇÃO (falha cedo se algum arquivo faltar)
        # -------------------------------------------------

        datasets = []

        for table_name, entity_name, pk in LOAD_ORDER:

            file_path = get_latest_json_path(file_system_client, entity_name)

            logging.info(f"Lendo {file_path}")

            content = (
                file_system_client
                .get_file_client(file_path)
                .download_file()
                .readall()
            )

            records = json.loads(content.decode("utf-8"))

            datasets.append((table_name, pk, records))

        # -------------------------------------------------
        # CARGA EM UMA ÚNICA TRANSAÇÃO
        # -------------------------------------------------

        conn = pyodbc.connect(conn_str, autocommit=False)
        cursor = conn.cursor()

        for table_name, pk, records in datasets:

            if not records:
                logging.info(f"dbo.{table_name}: sem registros, ignorada.")
                continue

            upsert_table(cursor, table_name, pk, records)

            logging.info(
                f"dbo.{table_name}: {len(records)} registros processados."
            )

        conn.commit()

        logging.info("Carga no banco de destino concluída com sucesso.")

    except Exception:

        if conn:
            conn.rollback()

        logging.exception("Erro durante a carga no banco de destino.")

        raise

    finally:

        if conn:
            conn.close()

        if service_client:
            service_client.close()


# =====================================================
# TIMER TRIGGER - CARGA NO BANCO DESTINO
# =====================================================

# Executa 1x ao dia, às 01:00 UTC, depois das extrações (00:00 UTC).

@app.timer_trigger(
    schedule="0 0 1 * * *",
    arg_name="loadTimer",
    run_on_startup=False,
    use_monitor=True
)
def load_destination(loadTimer: func.TimerRequest) -> None:

    load_destination_database()



# =====================================================
# CONFIGURAÇÃO DOS TIMER TRIGGERS
# =====================================================

# Todas as extrações executam diariamente à meia-noite UTC.


# =====================================================
# TIMER TRIGGER - CHAMADO
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_chamado(myTimer: func.TimerRequest) -> None:

    extract_table("chamado", "chamados")


# =====================================================
# TIMER TRIGGER - CATEGORIA
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_categoria(myTimer: func.TimerRequest) -> None:

    extract_table("categoria")


# =====================================================
# TIMER TRIGGER - ANALISTA
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_analista(myTimer: func.TimerRequest) -> None:

    extract_table("analista")


# =====================================================
# TIMER TRIGGER - CHAMADO SLA
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_chamado_sla(myTimer: func.TimerRequest) -> None:

    extract_table("chamado_sla")


# =====================================================
# TIMER TRIGGER - CHAMADO STATUS HISTORICO
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_chamado_status_historico(myTimer: func.TimerRequest) -> None:

    extract_table("chamado_status_historico")


# =====================================================
# TIMER TRIGGER - CLIENTE ORGANIZACAO
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_cliente_organizacao(myTimer: func.TimerRequest) -> None:

    extract_table("cliente_organizacao")


# =====================================================
# TIMER TRIGGER - CSAT AVALIACAO
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_csat_avaliacao(myTimer: func.TimerRequest) -> None:

    extract_table("csat_avaliacao")


# =====================================================
# TIMER TRIGGER - FILA
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_fila(myTimer: func.TimerRequest) -> None:

    extract_table("fila")


# =====================================================
# TIMER TRIGGER - SLA
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_sla(myTimer: func.TimerRequest) -> None:

    extract_table("sla")


# =====================================================
# TIMER TRIGGER - SOLICITANTE
# =====================================================

@app.timer_trigger(
    schedule="0 0 0 * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=True
)
def extract_solicitante(myTimer: func.TimerRequest) -> None:

    extract_table("solicitante")
