from fastapi import Depends, APIRouter, HTTPException
from fastapi import Request
from pydantic import BaseModel, Field
from typing import Optional
from typing import List
from connection.db_connection import SessionLocal
from sqlalchemy.orm import Session
from datetime import datetime, date
import logging, time, traceback, re
from decimal import Decimal
from sqlalchemy import text

moviment_rp = APIRouter()

class PutawayItem(BaseModel):
    pn: str
    description: str
    referencia: str
    qtd: float
    waybill: str
    processlines: str


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# ==================================================
#   ROTA PARA IMPORTAR OS DADOS ROMANEIO
#===================================================
logger = logging.getLogger("romaneio")
logging.basicConfig(level=logging.INFO)

@moviment_rp.post("/romaneio")
def putaway(items: List[PutawayItem], request: Request, db: Session = Depends(get_db)):
    conn = db.connection().connection
    cursor = conn.cursor()

    total = 0
    inseridos = 0
    atualizados = 0
    ignorados = 0

    for item in items:
        total += 1
        logger.info(f"Recebido item: {item}")

        # Verifica se já existe
        cursor.execute("""
            SELECT * FROM whsproductsputaway
            WHERE Reference=%s AND Waybill=%s AND PN=%s AND situationregistration <> 'E'
        """, (item.referencia, item.waybill, item.pn))
        row = cursor.fetchone()
        logger.info(f"Resultado SELECT: {row}")

        if row:
            # Pega RevisedQty e situationregistration
            try:
                idx_qty = [desc[0] for desc in cursor.description].index("RevisedQty")
                revised_qty = row[idx_qty]
            except ValueError:
                revised_qty = None

            try:
                idx_sit = [desc[0] for desc in cursor.description].index("situationregistration")
                situation = row[idx_sit]
            except ValueError:
                situation = None

            # logger.info(f"RevisedQty={revised_qty}, situation={situation}")

            # Só atualiza se ainda está como inserido
            if revised_qty == 0 and situation == 'I':
                # logger.info("Executando UPDATE...")
                cursor.execute("""
                    UPDATE whsproductsputaway
                    SET Qty=%s, Description=%s, processlines=%s, inputtype='import', situationregistration='A', dateregistration=%s
                    WHERE Reference=%s AND Waybill=%s AND PN=%s
                """, (item.qtd, item.description, item.processlines, datetime.now(),
                      item.referencia.strip(), item.waybill.strip(), item.pn.strip() ))
                atualizados += 1
            else:
                ignorados += 1
        else:
            # Faz INSERT
            # logger.info("Nenhum registro encontrado, executando INSERT...")
            cursor.execute("SELECT MAX(Id) FROM whsproductsputaway")
            max_id = cursor.fetchone()[0] or 0
            new_id = max_id + 1
            # logger.info(f"Novo Id calculado: {new_id}")

            cursor.execute("""
                INSERT INTO whsproductsputaway
                (Id, User_id, PN, Description, Reference, Qty, Waybill, processlines, datecreate, inputtype, situationregistration, dateregistration)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (new_id, 0, item.pn.strip(), item.description.strip(), item.referencia.strip(), item.qtd,
                  item.waybill.strip(), item.processlines, datetime.now(), 'import', 'I', datetime.now()))
            inseridos += 1

    conn.commit()
    cursor.close()
    conn.close()
    logger.info("Operação concluída com sucesso.")

    request.state.movlog["inserts"] = inseridos
    request.state.movlog["updates"] = atualizados
    request.state.movlog["total"] = total

    return {
        "status": "ok",
        "total": total,
        "inseridos": inseridos,
        "atualizados": atualizados,
        "ignorados": ignorados
    }

@moviment_rp.post("/atualiza-posicao")
def atualiza_posicao(db: Session = Depends(get_db)):
    conn = db.connection().connection
    cursor = conn.cursor()

    # Atualiza Position
    cursor.execute("""
        UPDATE whsproductsputaway
        INNER JOIN whsproducts ON whsproductsputaway.PN = whsproducts.PN
        SET whsproductsputaway.Position = whsproducts.Position
        WHERE (whsproductsputaway.Position = '' OR whsproductsputaway.Position IS NULL)
          AND (whsproducts.Position <> '' AND whsproducts.Position IS NOT NULL)
    """)
    pos_atualizados = cursor.rowcount

    # Atualiza Siccode
    cursor.execute("""
        UPDATE whsproductsputaway
        INNER JOIN whsproducts ON whsproductsputaway.PN = whsproducts.PN
        SET whsproductsputaway.siccode = whsproducts.siccode
        WHERE (whsproductsputaway.siccode = '' OR whsproductsputaway.siccode IS NULL)
          AND (whsproducts.siccode <> '' AND whsproducts.siccode IS NOT NULL)
    """)
    sic_atualizados = cursor.rowcount

    conn.commit()
    cursor.close()
    conn.close()


    return {
        "status": "ok",
        "posicoes_atualizadas": pos_atualizados,
        "siccodes_atualizados": sic_atualizados
    }

#-------------=====================------------------------------------------
#                  MOVIMENTO TAREFA
#============================================================================
def normaliza_data(valor):
    if valor is None:
        return None
    if isinstance(valor, str) and valor.upper() == "NULL":
        return None
    return valor


@moviment_rp.get("/tarefas")
def listar_tarefas(
    referencia: str = None,
    waybill: str = None,
    pn: str = None,
    operador: str = None,
    emergencial: bool = False,

    # novos filtros
    data_tipo: str = None,   # datecreate | start | end | aaf | grn | grn3
    data_ini: str = None,    # YYYY-MM-DD
    data_fim: str = None,    # YYYY-MM-DD
    ordenacao: int = 0,      # 0 | 1 | 2

    grn1: str = None,
    grn3: str = None,
    processdate: str = None,
    aaf: str = None,
    rnc: str = None,
    grn: str = None,

    db: Session = Depends(get_db)
):
    # logger.info("===== INICIO /tarefas =====")
    # logger.info(
    #     f"Parâmetros recebidos: referencia={referencia}, waybill={waybill}, pn={pn}, "
    #     f"operador={operador}, emergencial={emergencial}, "
    #     f"data_tipo={data_tipo}, data_ini={data_ini}, data_fim={data_fim}, "
    #     f"ordenacao={ordenacao}"
    # )

    conn = db.connection().connection
    cursor = conn.cursor()

    sql = """
        SELECT Reference, Waybill, operator_id,
               MAX(grn1) AS _grn1,
               COUNT(reference) AS _linhas,
               MAX(processlines) AS _processlines,
               MAX(processdate) AS _processdate,
               MAX(grn) AS _grn,
               MAX(grn3) AS _grn3,
               MAX(aaf) AS _aaf,
               MAX(rnc) AS _rnc,
               MIN(datecreate) AS _dCreat,
               MIN(DateProcessStart) AS _DateProcessStart,
               MAX(DateProcessEnd) AS _DateProcessEnd,
               MIN(Criticality) AS _Criticality
        FROM whsproductsputaway
        WHERE situationregistration <> 'E'
    """

    params = []

    # filtros básicos
    if referencia:
        sql += " AND Reference=%s"
        params.append(referencia.strip() )

    if waybill:
        sql += " AND Waybill=%s"
        params.append(waybill.strip() )

    if pn:
        sql += " AND PN=%s"
        params.append(pn.strip() )

    if operador:
        sql += " AND operator_id LIKE %s"
        params.append(f"%{operador}%")

    if emergencial:
        sql += " AND LEFT(Criticality,1)='E'"

    if grn1:
        sql += " AND GRN1=%s"
        params.append(grn1.strip())

    if grn3:
        sql += " AND GRN3=%s"
        params.append(grn3.strip())

    if processdate:
        sql += " AND processdate=%s"
        params.append(processdate.strip())

    if aaf:
        sql += " AND AAF=%s"
        params.append(aaf.strip())

    if rnc:
        sql += " AND RNC=%s"
        params.append(rnc.strip())

    if grn:
        sql += " AND GRN=%s"
        params.append(grn.strip())

    data_ini = normaliza_data(data_ini)
    data_fim = normaliza_data(data_fim)


    # filtro de período (igual Delphi)
    if data_tipo and data_ini and data_fim:
        if data_tipo == "datecreate":
            sql += " AND datecreate BETWEEN %s AND %s"
        elif data_tipo == "start":
            sql += " AND DateProcessStart BETWEEN %s AND %s"
        elif data_tipo == "end":
            sql += " AND DateProcessEnd BETWEEN %s AND %s"
        elif data_tipo == "aaf":
            sql += " AND aaf BETWEEN %s AND %s"
        elif data_tipo == "grn":
            sql += " AND grn BETWEEN %s AND %s"
        elif data_tipo == "grn3":
            sql += " AND grn3 BETWEEN %s AND %s"

        params.extend([data_ini, data_fim])

    # group by
    sql += " GROUP BY Reference, Waybill, operator_id"
    # , IFNULL(grn1, 1), grn1 | Tirou porque não esta trazendo, foi implementado no access 09/01/2026

    # ordenação
    if ordenacao == 0:
        sql += " ORDER BY _DateProcessStart"
    elif ordenacao == 1:
        sql += " ORDER BY _DateProcessStart IS NULL, _dCreat ASC"
    elif ordenacao == 2:
        sql += " ORDER BY _DateProcessEnd IS NULL, _dCreat ASC"

    # ===================== LOGS IMPORTANTES =====================
    # logger.info("SQL FINAL (com placeholders):")
    # logger.info(sql)
    #
    # logger.info("PARAMETROS:")
    # logger.info(params)

    # SQL apenas para visualização (NÃO usar em produção)
    sql_debug = sql
    for p in params:
        sql_debug = sql_debug.replace("%s", f"'{p}'", 1)

    # logger.info("SQL DEBUG (para copiar e colar no banco):")
    logger.info(sql_debug)
    # ============================================================

    cursor.execute(sql, tuple(params))
    rows = cursor.fetchall()

 #  logger.info(f"Total de registros retornados: {len(rows)}")

    colunas = [desc[0] for desc in cursor.description]
    resultado = [dict(zip(colunas, row)) for row in rows]

    cursor.close()
    conn.close()

 #   logger.info("===== FIM /tarefas =====")
    return resultado

#======================================================================================
#   IMPORTAÇÃO aurora071
#--------------------------------------------------------------------------------------

def executar_sql_em_lotes(cursor, conn, sql_template, resultados, chave, lote=5000, lote_min=500):
    total_afetados = 0
    lote_num = 1

    while True:
        sql = sql_template.format(lote=lote)
        try:
            start = time.time()
            afetados = cursor.execute(sql)
            conn.commit()
            duration = time.time() - start

            total_afetados += afetados
            print(f"Lote {lote_num} com {lote} registros: {afetados} afetados em {duration:.2f}s")

            if afetados == 0:
                break
            lote_num += 1

        except Exception as e:
            conn.rollback()
            print(f"Erro no lote {lote_num} com {lote} registros: {e}")

            # Se ainda dá para reduzir o lote, tenta novamente
            if lote > lote_min:
                lote = max(lote // 2, lote_min)
                print(f"Reduzindo lote para {lote} e tentando novamente...")
                continue
            else:
                resultados[chave] = f"erro: {str(e)}"
                break

    resultados[chave] = total_afetados

#=============================================================================================
#                 MOVIMENTO aurora071
#=============================================================================================
@moviment_rp.post("/aurora071/process")
def processar_aurora071(
    update_geral: bool = False,
    grn_log: bool = False,
    db: Session = Depends(get_db)
):
    conn = db.connection().connection
    cursor = conn.cursor()
    resultados = {}

    try:
        # 🔹 Atualização GRN1
        # logger.info("➡️ Iniciando atualização GRN1...")
        condicao = "" if update_geral else "AND (p.grn1='' OR p.grn1 IS NULL)"
        sql_template = f"""
            UPDATE whsproductsputaway p
                JOIN (
                    SELECT p.Id
                    FROM whsproductsputaway p
                    INNER JOIN whsaurora071 a
                        ON TRIM(p.reference) = TRIM(a.FileRefPrefix)
                        AND TRIM(p.PN) = TRIM(a.Item)
                    WHERE (p.grn1 IS NULL OR p.grn1 <> a.TXIssuedate)
                        {condicao}
                    LIMIT {{lote}}
                ) AS t ON p.Id = t.Id
                INNER JOIN whsaurora071 a
                    ON TRIM(p.reference) = TRIM(a.FileRefPrefix)
                    AND TRIM(p.PN) = TRIM(a.Item)
                SET p.grn1 = a.TXIssuedate;
        """
        executar_sql_em_lotes(cursor, conn, sql_template, resultados, "grn1")
        # logger.info("✅ Atualização GRN1 concluída.")

        # 🔹 Atualização GRN3
        # logger.info("➡️ Iniciando atualização GRN3...")
        condicao = "" if update_geral else "AND (p.grn3='' OR p.grn3 IS NULL)"
        sql_template = f"""
            UPDATE whsproductsputaway p
                JOIN (
                    SELECT p.Id
                    FROM whsproductsputaway p
                    INNER JOIN whsaurora071 a
                        ON TRIM(p.reference) = TRIM(a.FileRefPrefix)
                        AND TRIM(p.PN) = TRIM(a.Item)
                    WHERE (StockGoodsInwards = 'S') AND (p.grn3 IS NULL OR p.grn3 <> a.Receiptdate)
                        {condicao}
                    LIMIT {{lote}}
                ) AS t ON p.Id = t.Id
                INNER JOIN whsaurora071 a
                    ON TRIM(p.reference) = TRIM(a.FileRefPrefix)
                    AND TRIM(p.PN) = TRIM(a.Item)
                SET p.grn3 = a.Receiptdate;
        """
        executar_sql_em_lotes(cursor, conn, sql_template, resultados, "grn3")
        # logger.info("✅ Atualização GRN3 concluída.")

        # 🔹 Atualização GRN
        # logger.info("➡️ Iniciando atualização GRN...")
        condicao = "" if update_geral else "AND (p.GRN='' OR p.GRN IS NULL)"
        sql_template = f"""
            UPDATE whsproductsputaway p
                JOIN (
                    SELECT DISTINCT p.Id
                    FROM whsproductsputaway p
                    INNER JOIN whsaurora071 a
                        ON TRIM(p.reference) = TRIM(a.FileRefPrefix)
                        AND TRIM(p.PN) = TRIM(a.Item)
                        AND a.StockGoodsInwards IN ('G', 'S')
                    WHERE (p.GRN IS NULL OR p.GRN <> a.GRNNo)
                        {condicao}
                    LIMIT {{lote}}
                ) AS t ON p.Id = t.Id
                INNER JOIN whsaurora071 a
                    ON TRIM(p.reference) = TRIM(a.FileRefPrefix)
                    AND TRIM(p.PN) = TRIM(a.Item)
                    AND a.StockGoodsInwards IN ('G', 'S')
                SET p.GRN = a.GRNNo;
        """
        executar_sql_em_lotes(cursor, conn, sql_template, resultados, "grn")
        # logger.info("✅ Atualização GRN concluída.")

        # 🔹 Atualizações de log
        if grn_log:
            for campo, coluna in [("grn1", "TXIssuedate"), ("grn3", "Receiptdate"), ("GRN", "GRNNo")]:
                # logger.info(f"➡️ Iniciando atualização de log {campo}...")
                condicao = "" if update_geral else f"AND (l.{campo}='' OR l.{campo} IS NULL)"
                sql_template = f"""
                    UPDATE whsproductsputawaylog l
                        JOIN (
                            SELECT l.Id
                            FROM whsproductsputawaylog l
                            INNER JOIN whsaurora071 a
                                ON TRIM(l.reference) = TRIM(a.FileRefPrefix)
                                AND TRIM(l.PN) = TRIM(a.Item)
                            WHERE (l.{campo} IS NULL OR l.{campo} <> a.{coluna})
                                {condicao}
                            LIMIT {{lote}}
                        ) AS t ON l.Id = t.Id
                        INNER JOIN whsaurora071 a
                            ON TRIM(l.reference) = TRIM(a.FileRefPrefix)
                            AND TRIM(l.PN) = TRIM(a.Item)
                        SET l.{campo} = a.{coluna};
                """
                executar_sql_em_lotes(cursor, conn, sql_template, resultados, f"log_{campo}")
                # logger.info(f"✅ Atualização de log {campo} concluída.")

        # logger.info("➡️ Limpando tabela whsaurora071...")
        cursor.execute("TRUNCATE TABLE whsaurora071;")
        conn.commit()
        # logger.info("✅ Tabela whsaurora071 limpa.")

    finally:
        cursor.close()
        conn.close()

    return {"status": "ok", "resultados": resultados}

#========================================================================================================
#         MOVIMENTO auroraAAF
#--------------------------------------------------------------------------------------------------------

# 🔹 Função para converter datas para formato MySQL
def converter_data(valor: str) -> Optional[str]:
    if not valor or valor.strip() == "":
        return None
    for fmt in ["%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M:%S"]:
        try:
            dt = datetime.strptime(valor.strip(), fmt)
            return dt.strftime("%Y-%m-%d %H:%M:%S")  # formato aceito pelo MySQL
        except ValueError:
            continue
    return None

def executar_sql(cursor, conn, sql, resultados, chave, params=None):
    try:
        start = time.time()
        logging.info(f"Executando SQL [{chave}]: {sql} | Params: {params}")
        cursor.execute(sql, params) if params is not None else cursor.execute(sql)
        conn.commit()
        duration = time.time() - start
        afetados = cursor.rowcount

        resultados[chave] = {"afetados": afetados,"sql": sql,"params": params,"tempo_execucao": f"{duration:.4f}s"}

        logging.info("Execução [%s] afetou %s registros em %s",chave, afetados, f"{duration:.4f}s" )

        return afetados

    except Exception as e:
        conn.rollback()
        resultados[chave] = {"erro": str(e),"sql": sql,"params": params}
        logging.error("Erro ao executar [%s]: %s | Params: %r", chave, e, params)
        raise

@moviment_rp.post("/auroraAAF/process")
def processar_auroraAAF(
    request: Request,
    update_geral: bool = False,
    aaf_log: bool = False,
    aaf_tela: bool = False,
    linhas: list[dict] = None,
    db: Session = Depends(get_db)
):
    conn = db.connection().connection
    cursor = conn.cursor()
    resultados = {}
    total_afetados = 0
    linhas_fisicas_afetadas = 0
    conferencia = []

    # 🔹 CONTROLE REAL DE AFETADOS
    refs_atualizadas = set()

    try:
        cursor.execute("TRUNCATE TABLE whsauroraaaf")
        conn.commit()

        # ==================================================
        # 1️⃣ INSERÇÃO NA whsauroraaaf (IGUAL DELPHI)
        # ==================================================
        if linhas:
            for linha in linhas:
                # Regra idêntica ao Delphi
                if linha.get("flag_yes") != "YES" and linha.get("ImportRefCode") != "GRN No":

                    cursor.execute("""
                        INSERT INTO whsauroraaaf (
                            reference,
                            Waybill,
                            aaf,
                            Criticality,
                            grn1,
                            ImportRefCode,
                            situationregistration,
                            dateregistration
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                    """, (
                        linha.get("reference").strip(),
                        linha.get("Waybill").strip(),
                        linha.get("aaf").strip(),
                        linha.get("Criticality").strip(),
                        linha.get("grn1").strip(),
                        linha.get("ImportRefCode").strip(),
                        "I"
                    ))

            conn.commit()

        # ==================================================
        # 2️⃣ ATUALIZAÇÃO whsproductsputaway
        # ==================================================
        if aaf_tela and linhas:
            for idx, linha in enumerate(linhas, start=1):
                sql = """
                    UPDATE whsproductsputaway
                    SET aaf = %s,
                    Criticality = %s,
                    dateatualizeaaf = NOW()                        
                    WHERE Reference = %s
                """

                params = (
                    linha.get("aaf").strip(),
                    linha.get("Criticality").strip(),
                    linha.get("reference").strip()
                )

                if not update_geral:
                    sql += " AND aaf IS NULL"

                # executar_sql(cursor, conn, sql, resultados, f"aaf_tela_{idx}", params)
                afetados = executar_sql( cursor, conn, sql, resultados, f"aaf_tela_{idx}", params )

                linhas_fisicas_afetadas += afetados

                # 🔹 CONTA SOMENTE UMA VEZ POR REFERENCE
                if afetados > 0:
                    refs_atualizadas.add(linha.get("reference"))

                if aaf_log:
                    sql = """
                        UPDATE whsproductsputawaylog
                        SET aaf = %s,
                            Criticality = %s
                        WHERE Reference = %s
                    """
                    if not update_geral:
                        sql += " AND aaf IS NULL"

                    executar_sql(cursor, conn, sql, resultados, f"log_aaf_tela_{idx}", params)
                    total_afetados += resultados[f"log_aaf_tela_{idx}"]["afetados"]

        # ==================================================
        # 3️⃣ CONFERÊNCIA FINAL (BASEADA NA whsauroraaaf)
        # ==================================================
        cursor.execute("""
            SELECT
                a.reference,
                a.aaf              AS aaf_importado,
                p.aaf              AS aaf_aplicado,
                a.ImportRefCode    AS criticality_importado,
                p.Criticality      AS criticality_aplicado,
                p.dateatualizeaaf
            FROM whsauroraaaf a
            LEFT JOIN whsproductsputaway p
                ON p.reference = a.reference
            WHERE a.situationregistration = 'I'
            ORDER BY a.reference
        """)

        hoje = date.today()

        for ref, aaf_imp, aaf_apl, crit_imp, crit_apl, dt_atualiza in cursor.fetchall():
            divergencias = []
            status = "OK"


            # 🔹 PRIORIDADE 1 — ATUALIZADO
            if dt_atualiza and dt_atualiza.date() == hoje:
                status = "ATUALIZADO"
                observacao = "AAF atualizado hoje"

            else:
                # 🔹 DIVERGÊNCIAS
                if aaf_imp != aaf_apl:
                    divergencias.append("AAF diferente")

                # Se quiser reativar depois
                # if crit_imp != crit_apl:
                #     divergencias.append("Criticality diferente")

                if divergencias:
                    status = "DIVERGENTE"
                    observacao = "; ".join(divergencias)
                else:
                    observacao = ""

            conferencia.append({
                "reference": ref,
                "aaf_importado": aaf_imp,
                "aaf_aplicado": aaf_apl,
                "criticality_importado": crit_imp,
                "criticality_aplicado": crit_apl,
                "status": status,
                "observacao": observacao
            })

    finally:
        cursor.close()
        conn.close()

        request.state.movlog["inserts"] = 0
        request.state.movlog["updates"] = len(refs_atualizadas)
        request.state.movlog["total"] = len(linhas_fisicas_afetadas)

    # ==================================================
    # 4️⃣ RETORNO PARA O DELPHI
    # ==================================================
    return {
        "status": "ok",
        "total_afetados": len(refs_atualizadas),
        "linhas_fisicas_afetadas": linhas_fisicas_afetadas,
        "detalhes": resultados,
        "conferencia": conferencia
    }



#=====================================================================================================================
#                            TAREFAS Atribuir Operador
#---------------------------------------------------------------------------------------------------------------------
@moviment_rp.post("/tarefas/atribuir-operador")
def atribuir_operador(
    reference: str,
    waybill: str,
    operador: str,
    db: Session = Depends(get_db)
):
    conn = db.connection().connection
    cursor = conn.cursor()
    resultados = {}

    try:
        # Verifica se existe registro válido
        sql_select = f"""
            SELECT COUNT(*) 
            FROM whsproductsputaway
            WHERE Reference = '{reference}'
              AND Waybill = '{waybill}'
              AND situationregistration <> 'E'
        """
        cursor.execute(sql_select)
        count = cursor.fetchone()[0]

        if count > 0:
            sql_update = f"""
                UPDATE whsproductsputaway
                SET operator_id = '{operador}'
                WHERE TRIM(Reference) = TRIM('{reference}')
                  AND TRIM(Waybill) = TRIM('{waybill}')
            """
            cursor.execute(sql_update)
            conn.commit()
            resultados = {"atualizados": cursor.rowcount}
        else:
            resultados = {"atualizados": 0, "mensagem": "Nenhum registro encontrado"}
    finally:
        cursor.close()
        conn.close()

    return {"status": "ok", "resultados": resultados}

#================================================================================================
#                    GRAVAR O MOVIMENTO
#------------------------------------------------------------------------------------------------

class MovimentoPutaway(BaseModel):
    id: int = Field(0)
    pn: str
    reference: str
    waybill: str
    descricao: Optional[str] = ''
    posicao: Optional[str] = ''
    classe: Optional[str] = ''
    quantidade_revisada: float = 0.0
    volume: int = 0
    operador_id: Optional[str] = ''
    usuario_id: Optional[str] = ''
    avaria: Optional[bool] = False
    multipla_etiqueta: Optional[bool] = False

    # Campos opcionais que vinham da UI / Cells no Delphi (para preencher o LOG)
    lbl_qtd_total: Optional[float] = None
    grn1: Optional[str] = None
    processlines: Optional[int] = None
    processdate: Optional[str] = None  # string no formato esperado (se enviado)
    grn3: Optional[str] = None
    aaf: Optional[str] = None
    rnc: Optional[str] = None
    # campo que pode conter a data preenchida para DateProcessStart (equivalente a Cells[10,linha])
    cells_dateprocessstart: Optional[str] = None


@moviment_rp.post("/movimento/putaway")
def movimento_putaway(mov: MovimentoPutaway, db: Session = Depends(get_db)):
    """
    Rota mov. putaway traduzida do Delphi.

    - Mantém comportamento do Delphi (cálculo de etiquetas e acúmulo de User_Id).
    - Usa autoincrement para INSERT principal.
    - Grava LOG após UPDATE ou INSERT.
    - Permite lançamentos repetidos do mesmo PN.
    - Calcula totalizador da nota após cada lançamento.
    - Considera a nota identificada por Reference + Waybill.
    """

    logger.info(">>> [INICIO] movimento_putaway")
    logger.info(f"[REQUEST] Dados recebidos: {mov.dict()}")

    conn = db.connection().connection
    cursor = conn.cursor()

    try:
        # =========================================================
        # INICIAR TRANSAÇÃO
        # =========================================================
        conn.begin()

        # =========================================================
        # NORMALIZAR ENTRADA
        # =========================================================
        tx_codigo_id = int(mov.id or 0)
        quant_revisada_val = float(mov.quantidade_revisada or 0.0)
        volume_val = int(mov.volume or 0)

        usuario_token = (mov.usuario_id or '').strip()
        operador_id = int(mov.operador_id or 0)

        reference = (mov.reference or '').strip()
        waybill = (mov.waybill or '').strip()
        pn = (mov.pn or '').strip()
        descricao = (mov.descricao or '').strip()

        logger.info(
            f"[DATA] ID={tx_codigo_id} "
            f"QtdRevisada={quant_revisada_val} "
            f"Vol={volume_val} "
            f"Usuario={usuario_token} "
            f"Reference={reference} "
            f"Waybill={waybill} "
            f"PN={pn}"
        )

        # =========================================================
        # VARIÁVEIS DE CONTROLE
        # =========================================================
        TipoEtiqueta = 'N'

        StandardQty = 0.0
        LPSQty = 0.0
        UndeclaredSQty = 0.0

        MultiplaEtiqueta = False
        MaxVolume = volume_val
        GravaIniProcesso = False

        IdUser_new = usuario_token + "," if usuario_token else ""

        # =========================================================
        # SELECT INICIAL
        # =========================================================
        select_sql = """
            SELECT
                MAX(User_Id) AS User,
                SUM(COALESCE(RevisedQty, 0)) AS QtyLanc,
                SUM(COALESCE(Qty, 0)) AS QtyProc,
                MIN(DateProcessStart) AS DtProc,
                SUM(COALESCE(RevisedVolume, 0)) AS Volume
            FROM whsproductsputaway
            WHERE ID = %s
              AND Reference = %s
              AND Waybill = %s
              AND PN = %s
              AND COALESCE(situationregistration, '') <> 'E'
            FOR UPDATE
        """

        cursor.execute(
            select_sql,
            (
                tx_codigo_id,
                reference,
                waybill,
                pn
            )
        )

        row = cursor.fetchone()

        logger.info(f"[SQL-RESULT] Resultado SELECT: {row}")

        # =========================================================
        # UPDATE: REGISTRO EXISTENTE
        # =========================================================
        if row and tx_codigo_id != 0:

            logger.info("[FLOW] UPDATE - registro existente")

            IdUser_db = row[0] or ''
            QtdBanco = float(row[1] or 0.0)
            QtdProcesso = float(row[2] or 0.0)
            DtProc = row[3]
            VolumeDB = int(row[4] or 0)

            DifQtd = (
                    QtdBanco
                    + quant_revisada_val
                    - QtdProcesso
            )

            GravaIniProcesso = DtProc is None

            if VolumeDB > MaxVolume:
                MaxVolume = VolumeDB

            # -----------------------------------------------------
            # DEFINIR TIPO DE ETIQUETA
            # -----------------------------------------------------
            if QtdProcesso <= 0:

                UndeclaredSQty = quant_revisada_val
                TipoEtiqueta = 'F'

            else:

                if DifQtd <= 0:

                    StandardQty = quant_revisada_val
                    TipoEtiqueta = 'N'

                else:

                    if DifQtd >= quant_revisada_val:

                        LPSQty = DifQtd
                        TipoEtiqueta = 'L'

                    else:

                        LPSQty = DifQtd

                        StandardQty = (
                                quant_revisada_val - DifQtd
                        )

                        MultiplaEtiqueta = True

            logger.info(
                f"[DATA] Standard={StandardQty} "
                f"LPS={LPSQty} "
                f"Undeclared={UndeclaredSQty} "
                f"Multiple={MultiplaEtiqueta}"
            )

            # -----------------------------------------------------
            # ACUMULAR USUÁRIO
            # -----------------------------------------------------
            token_user = usuario_token + ","

            if usuario_token and token_user not in IdUser_db:

                if IdUser_db.endswith(','):
                    base = IdUser_db[:-1]
                else:
                    base = IdUser_db

                if base.strip() in ('', '0'):
                    IdUser_new = f"{usuario_token},"
                else:
                    IdUser_new = f"{base},{usuario_token},"

            else:
                IdUser_new = IdUser_db

            # -----------------------------------------------------
            # MONTAR UPDATE
            # -----------------------------------------------------
            update_parts = [
                "Print = 'F'",
                "typeprint = 'N'",
                "RevisedQty = COALESCE(RevisedQty, 0) + %s",
                "User_Id = %s"
            ]

            update_params = [
                quant_revisada_val,
                IdUser_new
            ]

            if GravaIniProcesso:
                update_parts.append(
                    "DateProcessStart = CURRENT_TIMESTAMP"
                )

            update_parts.extend([
                "StandardQty = COALESCE(StandardQty, 0) + %s",
                "LPSQty = COALESCE(LPSQty, 0) + %s",
                "UndeclaredSQty = COALESCE(UndeclaredSQty, 0) + %s"
            ])

            update_params.extend([
                StandardQty,
                LPSQty,
                UndeclaredSQty
            ])

            # -----------------------------------------------------
            # AVARIA
            # -----------------------------------------------------
            if mov.avaria:
                update_parts.append(
                    "breakdownQty = COALESCE(breakdownQty, 0) + %s"
                )

                update_params.append(
                    quant_revisada_val
                )

                update_parts.append(
                    "typeprint = 'A'"
                )

            # -----------------------------------------------------
            # DEMAIS CAMPOS
            # -----------------------------------------------------
            update_parts.extend([
                "RevisedVolume = %s",
                "Description = %s",
                "Position = %s",
                "siccode = %s",
                "situationregistration = 'A'",
                "dateregistration = CURRENT_TIMESTAMP"
            ])

            update_params.extend([
                MaxVolume,
                mov.descricao,
                mov.posicao,
                mov.classe
            ])

            update_sql = (
                    "UPDATE whsproductsputaway SET "
                    + ", ".join(update_parts)
                    + """
                    WHERE ID = %s
                      AND Reference = %s
                      AND Waybill = %s
                      AND PN = %s
                """
            )

            update_params.extend([
                tx_codigo_id,
                reference,
                waybill,
                pn
            ])

            logger.debug(f"[SQL-UPDATE] {update_sql}")
            logger.debug(f"[SQL-PARAMS] {update_params}")

            cursor.execute(
                update_sql,
                tuple(update_params)
            )

            mov.id = tx_codigo_id

        # =========================================================
        # INSERT: NOVO REGISTRO
        # =========================================================
        else:

            logger.info("[FLOW] INSERT - novo registro")

            TipoEtiqueta = 'F'
            UndeclaredSQty = quant_revisada_val

            if not IdUser_new:
                IdUser_new = (
                    usuario_token + ","
                    if usuario_token
                    else ""
                )

            breakdown_val = (
                quant_revisada_val
                if mov.avaria
                else 0.0
            )

            insert_sql = """
                INSERT INTO whsproductsputaway
                (
                    PN,
                    Description,
                    Position,
                    Qty,
                    datecreate,
                    operator_id,
                    Print,
                    typeprint,
                    RevisedQty,
                    User_Id,
                    StandardQty,
                    LPSQty,
                    UndeclaredSQty,
                    breakdownQty,
                    RevisedVolume,
                    Reference,
                    Waybill,
                    DateProcessStart,
                    situationregistration,
                    dateregistration
                )
                VALUES
                (
                    %s,
                    %s,
                    %s,
                    0,
                    CURRENT_TIMESTAMP,
                    %s,
                    'F',
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    CURRENT_TIMESTAMP,
                    'I',
                    CURRENT_TIMESTAMP
                )
            """

            typeprint_insert = (
                'A'
                if mov.avaria
                else 'F'
            )

            cursor.execute(
                insert_sql,
                (
                    pn,
                    descricao,
                    mov.posicao,
                    operador_id,
                    typeprint_insert,
                    quant_revisada_val,
                    IdUser_new,
                    StandardQty,
                    LPSQty,
                    UndeclaredSQty,
                    breakdown_val,
                    MaxVolume,
                    reference,
                    waybill
                )
            )

            mov.id = cursor.lastrowid

        # =========================================================
        # GRAVAR LOG
        # =========================================================
        logger.info("[FLOW] Gravando LOG")

        I = 1 if MultiplaEtiqueta else 0
        F = 2 if MultiplaEtiqueta else 0

        for cont in range(I, F + 1):

            if cont == 0:

                typeprint_val = TipoEtiqueta
                revisedqty_for_log = quant_revisada_val

            elif cont == 1:

                typeprint_val = "N"
                revisedqty_for_log = StandardQty

            else:

                typeprint_val = "L"
                revisedqty_for_log = LPSQty

            if mov.avaria:
                typeprint_val = "A"

            user_id_log = None

            if usuario_token:
                try:
                    user_id_log = int(usuario_token)
                except (ValueError, TypeError):
                    user_id_log = usuario_token

            insert_log_sql = """
                INSERT INTO whsproductsputawaylog
                (
                    Id_whsprod,
                    Reference,
                    Waybill,
                    PN,
                    Description,
                    Position,
                    siccode,
                    Qty,
                    operator_id,
                    datecreate,
                    Print,
                    typeprint,
                    User_Id,
                    RevisedQty,
                    breakdownQty,
                    RevisedVolume,
                    releasedQty,
                    situationregistration,
                    dateregistration
                )
                VALUES
                (
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    CURRENT_TIMESTAMP,
                    'F',
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    'I',
                    CURRENT_TIMESTAMP
                )
            """

            cursor.execute(
                insert_log_sql,
                (
                    mov.id,
                    reference,
                    waybill,
                    pn,
                    descricao,
                    mov.posicao,
                    mov.classe,
                    quant_revisada_val,
                    operador_id,
                    typeprint_val,
                    user_id_log,
                    revisedqty_for_log,
                    quant_revisada_val if mov.avaria else 0.0,
                    MaxVolume,
                    quant_revisada_val
                )
            )

        # =========================================================
        # TOTALIZADOR DA NOTA
        # =========================================================
        logger.info(
            "[FLOW] Calculando totalizador da nota"
        )

        totalizador_sql = """
            SELECT
                COUNT(DISTINCT PN) AS TotalItens,
                COUNT(*) AS TotalRegistros,
                COALESCE(SUM(COALESCE(Qty, 0)), 0)
                    AS QuantidadeTotal,
                COALESCE(SUM(COALESCE(RevisedQty, 0)), 0)
                    AS QuantidadeRevisada,
                COALESCE(SUM(COALESCE(StandardQty, 0)), 0)
                    AS StandardQty,
                COALESCE(SUM(COALESCE(LPSQty, 0)), 0)
                    AS LPSQty,
                COALESCE(SUM(COALESCE(UndeclaredSQty, 0)), 0)
                    AS UndeclaredSQty,
                COALESCE(SUM(COALESCE(BreakdownQty, 0)), 0)
                    AS BreakdownQty,
                COALESCE(SUM(COALESCE(RevisedVolume, 0)), 0)
                    AS TotalVolumes,
                COALESCE(
                    SUM(
                        CASE
                            WHEN Qty > RevisedQty THEN Qty - RevisedQty
                            ELSE 0
                        END
                    ),
                    0
                ) AS TotalFaltante

            FROM whsproductsputaway
            WHERE Reference = %s
              AND Waybill = %s
              AND COALESCE(situationregistration, '') <> 'E'
        """

        cursor.execute(
            totalizador_sql,
            (
                reference,
                waybill
            )
        )

        totalizador = cursor.fetchone()

        totais_nota = {
            "total_itens": int(totalizador[0] or 0),
            "total_registros": int(totalizador[1] or 0),
            "quantidade_total": float(totalizador[2] or 0),
            "quantidade_revisada": float(totalizador[3] or 0),
            "standardqty": float(totalizador[4] or 0),
            "lpsqty": float(totalizador[5] or 0),
            "undeclaredsqty": float(totalizador[6] or 0),
            "breakdownqty": float(totalizador[7] or 0),
            "total_volumes": float(totalizador[8] or 0),
            "toal_faltante": float(totalizador[9] or 0),
        }

        logger.info(
            f"[TOTALIZADOR] Reference={reference} "
            f"Waybill={waybill} "
            f"Totais={totais_nota}"
        )

        # =========================================================
        # COMMIT ÚNICO
        # =========================================================
        conn.commit()

        logger.info(
            ">>> [SUCESSO] movimento_putaway finalizado"
        )

        # =========================================================
        # RETORNO
        # =========================================================
        return {
            "status": "ok",
            "id": mov.id,
            "reference": reference,
            "waybill": waybill,
            "totalizador": totais_nota
        }

    except Exception as e:

        logger.exception(
            "[ERRO] Exceção na rotina movimento_putaway"
        )

        try:
            conn.rollback()
        except Exception:
            pass

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        logger.info(
            "[FINALIZAÇÃO] Fechando cursor/conexão"
        )

        try:
            cursor.close()
        except Exception:
            pass

        try:
            conn.close()
        except Exception:
            pass

# @moviment_rp.post("/movimento/putaway")
# def movimento_putaway(mov: MovimentoPutaway, db: Session = Depends(get_db)):
#     """
#     Rota mov. putaway traduzida do Delphi.
#     - Mantém comportamento do Delphi (calculo etiquetas, acumulo User_Id no registro principal)
#     - Usa autoincrement (cursor.lastrowid) para INSERT principal
#     - Grava LOG sempre (após UPDATE ou INSERT)
#     - whsproductsputawaylog.User_Id recebe apenas usuario atual (numérico)
#     """
#     logger.info(">>> [INICIO] movimento_putaway (rotina completa estilo Delphi)")
#     logger.info(f"[REQUEST] Dados recebidos: {mov.dict()}")
#
#     # conexão crua (pymysql expected)
#     conn = db.connection().connection
#     cursor = conn.cursor()
#
#     try:
#         # 🔒 Inicia transação
#         conn.begin()
#
#         # ----------------------------
#         # Normaliza entrada
#         # ----------------------------
#         tx_codigo_id = int(mov.id or 0)
#         quant_revisada_val = float(mov.quantidade_revisada or 0.0)
#         volume_val = int(mov.volume or 0)
#         usuario_token = (mov.usuario_id or '').strip()   # ex: '19'
#         operador_id = (mov.operador_id or '').strip()    # ex: '22'
#
#         logger.info(f"[STEP] Normalizando valores de entrada")
#         logger.info(f"[DATA] ID={tx_codigo_id} QtdRevisada={quant_revisada_val} Vol={volume_val} Usuario={usuario_token}")
#
#         # Variáveis Delphi-style
#         TipoEtiqueta = 'N'
#         StandardQty = 0.0
#         LPSQty = 0.0
#         UndeclaredSQty = 0.0
#         MultiplaEtiqueta = False
#         MaxVolume = volume_val
#         GravaIniProcesso = False
#
#         IdUser_new = usuario_token + "," if usuario_token else ""
#
#         # ----------------------------
#         # SELECT inicial (equivalente Delphi) COM LOCK
#         # ----------------------------
#         logger.info("[SQL] Executando SELECT inicial estilo Delphi")
#         select_sql = """
#             SELECT
#               MAX(User_Id) AS User,
#               SUM(COALESCE(RevisedQty,0)) AS QtyLanc,
#               SUM(COALESCE(Qty,0)) AS QtyProc,
#               MIN(DateProcessStart) AS DtProc,
#               SUM(COALESCE(RevisedVolume,0)) AS Volume
#             FROM whsproductsputaway
#             WHERE ID = %s
#               AND Reference = %s
#               AND Waybill = %s
#               AND PN = %s
#               AND COALESCE(situationregistration,'') <> 'E'
#             FOR UPDATE
#         """
#         cursor.execute(select_sql, (tx_codigo_id, mov.reference, mov.waybill, mov.pn))
#         row = cursor.fetchone()
#         logger.info(f"[SQL-RESULT] Resultado SELECT: {row}")
#
#         # ----------------------------
#         # Se registro existe: UPDATE
#         # ----------------------------
#         if row and tx_codigo_id != 0:
#             logger.info("[FLOW] Fluxo UPDATE → registro existente encontrado")
#             IdUser_db = row[0] or ''
#             QtdBanco = float(row[1] or 0.0)
#             QtdProcesso = float(row[2] or 0.0)
#             DtProc = row[3]
#             VolumeDB = int(row[4] or 0)
#
#             logger.info(f"[DATA] Banco={QtdBanco} Processo={QtdProcesso} DtProc={DtProc} VolumeDB={VolumeDB}")
#
#             DifQtd = QtdBanco + quant_revisada_val - QtdProcesso
#             logger.info(f"[DATA] DifQtd calculado: {DifQtd}")
#
#             GravaIniProcesso = (DtProc is None)
#             if GravaIniProcesso:
#                 logger.info("[FLOW] GravaIniProcesso = TRUE → será gravado DateProcessStart (UPDATE)")
#
#             if VolumeDB > MaxVolume:
#                 MaxVolume = VolumeDB
#
#             if QtdProcesso <= 0:
#                 UndeclaredSQty = quant_revisada_val
#                 TipoEtiqueta = 'F'
#                 logger.info("[FLOW] TipoEtiqueta=F (Undeclared)")
#             else:
#                 if DifQtd <= 0:
#                     StandardQty = quant_revisada_val
#                     TipoEtiqueta = 'N'
#                     logger.info("[FLOW] TipoEtiqueta=N (Standard)")
#                 else:
#                     if DifQtd >= quant_revisada_val:
#                         LPSQty = DifQtd
#                         TipoEtiqueta = 'L'
#                         logger.info("[FLOW] TipoEtiqueta=L (LPS)")
#                     else:
#                         LPSQty = DifQtd
#                         StandardQty = quant_revisada_val - DifQtd
#                         MultiplaEtiqueta = True
#                         logger.info("[FLOW] TipoEtiqueta=N+L (Múltiplas etiquetas)")
#
#             logger.info(f"[DATA] Standard={StandardQty} LPS={LPSQty} Undeclared={UndeclaredSQty} Multiple={MultiplaEtiqueta}")
#
#             token_user = usuario_token + ","
#             if usuario_token and (token_user not in IdUser_db):
#                 if IdUser_db.endswith(','):
#                     base = IdUser_db[:-1]
#                 else:
#                     base = IdUser_db
#                 if base.strip() in ('', '0'):
#                     IdUser_new = f"{usuario_token},"
#                 else:
#                     IdUser_new = f"{base},{usuario_token},"
#             else:
#                 IdUser_new = IdUser_db
#
#             logger.info(f"[DATA] User_Id final (UPDATE): {IdUser_new}")
#
#             update_parts = []
#             update_params = []
#
#             update_parts.append("Print='F'")
#             update_parts.append("typeprint='N'")
#             update_parts.append("RevisedQty = COALESCE(RevisedQty,0) + %s")
#             update_params.append(quant_revisada_val)
#             update_parts.append("User_Id = %s")
#             update_params.append(IdUser_new)
#
#             if GravaIniProcesso:
#                 update_parts.append("DateProcessStart=CURRENT_TIMESTAMP")
#
#             update_parts.append("StandardQty = COALESCE(StandardQty,0) + %s")
#             update_params.append(StandardQty)
#             update_parts.append("LPSQty = COALESCE(LPSQty,0) + %s")
#             update_params.append(LPSQty)
#             update_parts.append("UndeclaredSQty = COALESCE(UndeclaredSQty,0) + %s")
#             update_params.append(UndeclaredSQty)
#
#             # if mov.avaria:
#             #     update_parts.append("breakdownQty = COALESCE(breakdownQty,0) + %s")
#             #     update_params.append(quant_revisada_val)
#
#             if mov.avaria:
#                 update_parts.append("breakdownQty = COALESCE(breakdownQty,0) + %s")
#                 update_params.append(quant_revisada_val)
#                 update_parts.append("typeprint='A'")
#
#
#             update_parts.extend([
#                 "RevisedVolume = %s",
#                 "Description = %s",
#                 "Position = %s",
#                 "siccode = %s",
#                 "situationregistration='A'",
#                 "dateregistration=CURRENT_TIMESTAMP"
#             ])
#             update_params.extend([
#                 MaxVolume,
#                 mov.descricao,
#                 mov.posicao,
#                 mov.classe
#             ])
#
#             update_sql = (
#                 "UPDATE whsproductsputaway SET " +
#                 ", ".join(update_parts) +
#                 " WHERE ID=%s AND Reference=%s AND Waybill=%s AND PN=%s"
#             )
#             update_params.extend([tx_codigo_id, mov.reference.strip(), mov.waybill, mov.pn])
#
#             logger.debug(f"[SQL-UPDATE] {update_sql}")
#             logger.debug(f"[SQL-PARAMS] {update_params}")
#
#             cursor.execute(update_sql, tuple(update_params))
#             # ❌ commit removido aqui — commit único no final
#
#             mov.id = tx_codigo_id
#
#         # ----------------------------
#         # INSERT (registro novo)
#         # ----------------------------
#         else:
#             logger.info("[FLOW] Fluxo INSERT → nenhum registro encontrado (novo)")
#             TipoEtiqueta = "F"
#             UndeclaredSQty = quant_revisada_val
#
#             if IdUser_new == "":
#                 IdUser_new = usuario_token + "," if usuario_token else ""
#
#             breakdown_val = quant_revisada_val if mov.avaria else 0.0
#
#             insert_sql = """
#                 INSERT INTO whsproductsputaway
#                 (PN, Description, Position, Qty, datecreate, operator_id,
#                  Print, typeprint, RevisedQty, User_Id,
#                  StandardQty, LPSQty, UndeclaredSQty, breakdownQty,
#                  RevisedVolume, Reference, Waybill, DateProcessStart,
#                  situationregistration, dateregistration)
#                 VALUES
#                 (%s,%s,%s,0,CURRENT_TIMESTAMP,%s,
#                  'F','F',%s,%s,
#                  %s,%s,%s,%s,
#                  %s,%s,%s,CURRENT_TIMESTAMP,
#                  'I',CURRENT_TIMESTAMP)
#             """
#
#             logger.debug(f"[SQL-INSERT] {insert_sql}")
#             logger.debug(f"[SQL-PARAMS] {mov.dict()}")
#
#             cursor.execute(insert_sql, (
#                 mov.pn,
#                 mov.descricao,
#                 mov.posicao,
#                 operador_id,
#                 quant_revisada_val,
#                 IdUser_new,
#                 StandardQty,
#                 LPSQty,
#                 UndeclaredSQty,
#                 breakdown_val,
#                 MaxVolume,
#                 mov.reference.strip(),  # remove espaços antes de inserir
#                 mov.waybill.strip()  # remove espaços antes de inserir
#             ))
#
#             mov.id = cursor.lastrowid
#
#         # ----------------------------
#         # GRAVAR LOG — SEMPRE
#         # ----------------------------
#         logger.info("[FLOW] Gravando LOG (sempre executado após UPDATE/INSERT)")
#
#         I = 1 if MultiplaEtiqueta else 0
#         F = 2 if MultiplaEtiqueta else 0
#
#         for cont in range(I, F + 1):
#             if cont == 0:
#                 typeprint_val = TipoEtiqueta
#                 revisedqty_for_log = quant_revisada_val
#             elif cont == 1:
#                 typeprint_val = "N"
#                 revisedqty_for_log = StandardQty
#             else:
#                 typeprint_val = "L"
#                 revisedqty_for_log = LPSQty
#
#             if mov.avaria:
#                 typeprint_val = "A"
#
#             user_id_log = None
#             if usuario_token:
#                 try:
#                     user_id_log = int(usuario_token)
#                 except:
#                     user_id_log = usuario_token
#
#
#
#             insert_log_sql = """
#                 INSERT INTO whsproductsputawaylog
#                 (Id_whsprod, Reference, Waybill, PN, Description, Position, siccode,
#                  Qty, operator_id, datecreate, Print, typeprint, User_Id,
#                  RevisedQty, breakdownQty, RevisedVolume, releasedQty,
#                  situationregistration, dateregistration)
#                 VALUES
#                 (%s,%s,%s,%s,%s,%s,%s,
#                  %s,%s,CURRENT_TIMESTAMP,'F',%s,%s,
#                  %s,%s,%s,%s,'I',CURRENT_TIMESTAMP)
#             """
#
#             logger.debug(f"[SQL-INSERT-LOG] {insert_log_sql}")
#             logger.debug(f"[SQL-PARAMS] cont={cont}")
#
#             cursor.execute(insert_log_sql, (
#                 mov.id,
#                 mov.reference.strip(),  # remove espaços extras
#                 mov.waybill.strip(),
#                 mov.pn.strip(),
#                 mov.descricao.strip(),
#                 mov.posicao,
#                 mov.classe,
#                 quant_revisada_val,
#                 operador_id,
#                 typeprint_val,
#                 user_id_log,
#                 revisedqty_for_log,
#                 quant_revisada_val if mov.avaria else 0.0,
#                 MaxVolume,
#                 quant_revisada_val
#             ))
#
#         # ✅ COMMIT ÚNICO NO FINAL
#         conn.commit()
#         logger.info(">>> [SUCESSO] movimento_putaway finalizado com sucesso")
#         return {"status": "ok", "id": mov.id}
#
#     except Exception as e:
#         logger.exception("[ERRO] Exceção geral na rotina movimento_putaway")
#         try:
#             conn.rollback()
#         except:
#             pass
#         raise HTTPException(status_code=500, detail=str(e))
#
#     finally:
#         logger.info("[FINALIZAÇÃO] Fechando cursor/conexão")
#         try:
#             cursor.close()
#         except:
#             pass
#         try:
#             conn.close()
#         except:
#             pass


#====================================================
#            Aurora071
#----------------------------------------------------
class Aurora071Item(BaseModel):
    DocType: str
    FileRef: str
    Item: str
    StockGoodsInwards: Optional[str]
    Receiptdate: Optional[str]
    TXIssuedate: Optional[str]
    GRNNo: Optional[str]
    PMP: Optional[str]



def br_to_us(date_str: str) -> str:
    """Converte 'DD/MM/YYYY' para 'YYYY-MM-DD'."""
    try:
        return datetime.strptime(date_str, "%d/%m/%Y").strftime("%Y-%m-%d")
    except Exception:
        return date_str  # se já estiver no formato certo, retorna como está

# ============ ROTA ===================================
@moviment_rp.post("/whsaurora071/import")
def import_whsaurora071(
    itens: list[Aurora071Item],
    request: Request,
    db: Session = Depends(get_db)
):
    try:
        # Limpa a tabela antes da importação
        db.execute(text("TRUNCATE TABLE whsaurora071"))

        # SQL ajustado com INSERT IGNORE
        sql = text("""
            INSERT IGNORE INTO whsaurora071
            (DocType, FileRef, Item, StockGoodsInwards,
             Receiptdate, TXIssuedate, GRNNo, PMP,
             situationregistration, dateregistration)
            VALUES
            (:DocType, :FileRef, :Item, :StockGoodsInwards,
             :Receiptdate, :TXIssuedate, :GRNNo, :PMP,
             'I', NOW())
        """)

        chaves = set()
        registros_salvos = 0

        for item in itens:
            # Chave composta com todos os campos recebidos
            chave = (
                item.DocType,
                item.FileRef,
                item.Item,
                item.StockGoodsInwards,
                item.Receiptdate,
                item.TXIssuedate,
                item.GRNNo,
                item.PMP
            )

            if chave in chaves:
                # Ignora duplicados silenciosamente
                continue
            chaves.add(chave)

            db.execute(sql, item.model_dump())
            registros_salvos += 1

        db.commit()

        request.state.movlog["inserts"] = registros_salvos
        request.state.movlog["updates"] = 0
        request.state.movlog["total"] = registros_salvos

        return {
            "status": "ok",
            "records": registros_salvos
        }

    except Exception as e:
        db.rollback()
        import traceback
        print("Erro na importação:", traceback.format_exc())
        raise HTTPException(status_code=500, detail=str(e))

# ===================================================================================
#                   Atualizar os dados da referência
# ===================================================================================
class AtualizaMovimento(BaseModel):
    reference: str
    waybill: Optional[str] = None
    processlines: Optional[int] = None
    aaf: Optional[str] = None

@moviment_rp.post("/atualiza-movimento")
def atualiza_movimento(
    item: AtualizaMovimento,
    db: Session = Depends(get_db)
):
    try:
        conn = db.connection().connection
        cursor = conn.cursor()

        logging.info(
            "Atualizando movimento - Reference: %s",
            item.reference
        )

        # Referência é obrigatória
        if not item.reference:
            raise HTTPException(
                status_code=400,
                detail="O campo reference é obrigatório"
            )

        # Trata a data AAF
        aaf = None

        if item.aaf:
            try:
                aaf = datetime.strptime(
                    item.aaf,
                    "%d/%m/%Y %H:%M:%S"
                ).strftime("%Y-%m-%d %H:%M:%S")

            except ValueError:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Data AAF inválida: '{item.aaf}'. "
                        "Formato esperado: DD/MM/YYYY HH:MM:SS"
                    )
                )

        cursor.execute("""
            UPDATE whsproductsputaway
            SET
                waybill      = %s,
                processlines = %s,
                aaf          = %s
            WHERE reference = %s
        """, (
            item.waybill,
            item.processlines,
            aaf,
            item.reference
        ))

        # Verifica se encontrou o registro
        if cursor.rowcount == 0:
            conn.rollback()
            conn.close()

            raise HTTPException(
                status_code=404,
                detail=f"Referência '{item.reference}' não encontrada"
            )

        conn.commit()
        conn.close()

        return {
            "message": "Dados atualizados com sucesso",
            "reference": item.reference
        }

    except HTTPException:
        raise

    except Exception as e:
        print("Erro ao atualizar movimento:", e)
        traceback.print_exc()

        try:
            conn.rollback()
            conn.close()
        except Exception:
            pass

        raise HTTPException(
            status_code=400,
            detail=str(e)
        )
# ===============================================================================================
#
# ======================================================================================
#   PROCESSAMENTO DA TABELA whsaurora006
# --------------------------------------------------------------------------------------

# Definição do modelo recebido do Delphi
class ReservationItem(BaseModel):
    podate: Optional[str] = None
    ponumber: Optional[str] = None
    polinenumber: Optional[str] = None
    itemcode: str
    itemdescription: Optional[str] = None
    sonumber: Optional[str] = None
    solinenumber: Optional[str] = None
    actionqty: Optional[str] = None
    customername: Optional[str] = None
    customerreference: Optional[str] = None


class ReservationPayload(BaseModel):
    reservations: List[ReservationItem]


@moviment_rp.post("/aurora006/process")
def processar_aurora006(
    payload: ReservationPayload,
    db: Session = Depends(get_db)
):
    conn = db.connection().connection
    cursor = conn.cursor()

    total = len(payload.reservations)

    # 1. Aplica limpeza completa de dados antes da montagem das chaves e do insert
    dados = [
        (
            convert_date(item.podate),
            limpar_texto(item.ponumber),
            limpar_texto(item.polinenumber),
            limpar_texto(item.itemcode),
            limpar_texto(item.itemdescription),
            limpar_texto(item.sonumber),
            limpar_texto(item.solinenumber),
            converter_decimal(item.actionqty),
            limpar_texto(item.customername),
            limpar_texto(item.customerreference)
        )
        for item in payload.reservations
    ]

    # 2. Monta as chaves compostas sanitizadas (PO + Line + Item + SO + SOLine)
    chaves_lote = [
        (
            d[1] or '', # ponumber
            d[2] or '', # polinenumber
            d[3] or '', # itemcode
            d[5] or '', # sonumber
            d[6] or ''  # solinenumber
        )
        for d in dados
    ]

    # 3. Consulta rápida no banco para mapear a contagem real de inserções vs atualizações
    sql_existentes = """
        SELECT 
            COALESCE(ponumber, ''), 
            COALESCE(polinenumber, ''), 
            COALESCE(itemcode, ''),
            COALESCE(sonumber, ''),
            COALESCE(solinenumber, '')
        FROM whsaurora006
        WHERE (
            COALESCE(ponumber, ''), 
            COALESCE(polinenumber, ''), 
            COALESCE(itemcode, ''),
            COALESCE(sonumber, ''),
            COALESCE(solinenumber, '')
        ) IN %s
    """

    existentes_set = set()
    if chaves_lote:
        cursor.execute(sql_existentes, (tuple(chaves_lote),))
        existentes_set = {(r[0], r[1], r[2], r[3], r[4]) for r in cursor.fetchall()}

    atualizados = sum(1 for c in chaves_lote if c in existentes_set)
    inseridos = total - atualizados

    # 4. Executa o UPSERT em lote
    sql_upsert = """
        INSERT INTO whsaurora006
        (
            podate, ponumber, polinenumber, itemcode, itemdescription, 
            sonumber, solinenumber, actionqty, customername, customerreference, 
            situationregistration, dateregistration
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'I', NOW()) 
        ON DUPLICATE KEY UPDATE 
            podate = VALUES(podate), 
            itemdescription = VALUES(itemdescription), 
            actionqty = VALUES(actionqty), 
            customername = VALUES(customername), 
            customerreference = VALUES(customerreference), 
            situationregistration = 'A', 
            dateregistration = NOW();
    """

    try:
        cursor.executemany(sql_upsert, dados)
        conn.commit()

    except Exception as e:
        conn.rollback()
        raise HTTPException(status_code=500, detail=f"Erro no processamento: {str(e)}")
    finally:
        cursor.close()

    return {
        "total_recebido": str(total),
        "inseridos": str(inseridos),
        "atualizados": str(atualizados),
        "ignorados": "0"
    }

def converter_decimal(valor: Optional[str]) -> Optional[Decimal]:
    if valor is None:
        return None

    valor_str = str(valor).strip()

    # Se estiver vazio ou for string sem valor, grava NULL no MySQL
    if not valor_str:
        return None

    try:
        # Substitui vírgula decimal brasileira por ponto e remove espaços
        valor_limpo = valor_str.replace(",", ".").replace(" ", "")
        return Decimal(valor_limpo)
    except Exception:
        return None

def limpar_texto(valor: Optional[str]) -> Optional[str]:
    """Remove espaços nas extremidades e reduz múltiplos espaços internos a apenas um."""
    if valor is None:
        return None
    texto = str(valor).strip()
    if not texto:
        return None
    return re.sub(r'\s+', ' ', texto)


def convert_date(valor: Optional[str]) -> Optional[str]:
    if not valor:
        return None

    # Limpa espaços nas extremidades e quebras de linha
    valor_limpo = str(valor).strip()
    if not valor_limpo or valor_limpo.lower() in ["null", "none", "00/00/0000", "0000-00-00"]:
        return None

    # Formatos suportados (ISO e BR / com e sem hora)
    formatos = [
        "%Y-%m-%d %H:%M:%S",  # 2026-07-13 00:00:00
        "%d/%m/%Y %H:%M:%S",  # 13/07/2026 00:00:00
        "%d-%m-%Y %H:%M:%S",  # 13-07-2026 00:00:00
        "%Y-%m-%d",  # 2026-07-13
        "%d/%m/%Y",  # 13/07/2026
        "%d-%m-%Y",  # 13-07-2026
        "%Y/%m/%d",  # 2026/07/13
    ]

    # Trata caso a data venha no formato ISO T-separated (ex: 2026-07-13T00:00:00)
    valor_limpo = valor_limpo.replace("T", " ")

    for fmt in formatos:
        try:
            dt = datetime.strptime(valor_limpo, fmt)
            # Retorna no formato padrao que o MySQL DATETIME aceita
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue

    return None