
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
