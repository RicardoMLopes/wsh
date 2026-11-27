import re
import uuid
import time
import unicodedata
import tempfile
import logging
from sqlalchemy import text, bindparam
from pathlib import Path
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from datetime import date, timedelta
from fastapi import (
    APIRouter,
    Request,
    Depends,
    HTTPException,
    UploadFile,
    File,
    Query,
    Form
    )
from typing import Optional
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.orm import Session
from openpyxl import load_workbook
from connection.db_connection import SessionLocal
from wsh.inventario.function import (gerar_previa_registros,
                                     analisar_planilha,
                                     limpar_analises_expiradas,
                                     converter_valor,
                                     converter_decimal,
                                     validar_decimal,
                                     validar_boolean,
                                     validar_valor_mysql,
                                     identificar_tipo_excel,
                                     normalizar_cabecalho, analisar_planilha_atualizacao,
                                     normalizar_cabecalho_atualizacao,
                                     formatar_valor_br,
                                     formatar_booleano,
                                     valor_vazio,
                                     converter_contagem_atualizacao,
                                     )

from io import BytesIO
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.utils import get_column_letter
from fastapi.responses import StreamingResponse


# ==========================================================
# CONFIGURAÇÕES
# ==========================================================

inventario_rp = APIRouter()

BASE_DIR = Path(__file__).resolve().parents[1]

templates = Jinja2Templates(
    directory=str(BASE_DIR / "templates")
)

TAMANHO_MAXIMO_ARQUIVO = 50 * 1024 * 1024
TAMANHO_LOTE = 1000
TEMPO_EXPIRACAO_ANALISE = 3600
PASTA_TEMPORARIA = Path(tempfile.gettempdir()) / "inventario_importacoes"

PASTA_TEMPORARIA.mkdir(parents=True, exist_ok=True)


# ==========================================================
# ARQUIVOS TEMPORÁRIOS
# ==========================================================

# Identificador da análise -> arquivo temporário.
#
# Observação:
# Este controle fica em memória do processo.
# Se o servidor reiniciar, as análises pendentes serão perdidas.

ARQUIVOS_ANALISADOS = {}
PICKING_EMERGENCIAL_ANALISES = {}

CAMPOS_ATUALIZACAO = {
    "retira": "just_retira",
    "sobrante": "sobrante_reclamacao_cliente",
    "emergencial": "just_emergencial",
    "fiscal": "just_fiscal_sem_grn1"
}



# ==========================================================
# CONEXÃO COM BANCO
# ==========================================================

def get_db():

    db = SessionLocal()

    try:
        yield db

    finally:
        db.close()


# ==========================================================
# MODELOS
# ==========================================================

class ImportacaoInventarioRequest(BaseModel):

    confirmar: bool = False

    token: str


# ==========================================================
# ESTRUTURA DA PLANILHA
# ==========================================================

ESTRUTURA_INVENTARIO = {

    "pn": {
        "campo": "pn",
        "tipo": "VARCHAR",
        "tamanho": 15,
        "nullable": False
    },

    "position": {
        "campo": "position",
        "tipo": "VARCHAR",
        "tamanho": 6,
        "nullable": False
    },

    "positionaux": {
        "campo": "position_aux",
        "tipo": "VARCHAR",
        "tamanho": 50,
        "nullable": True
    },

    "description": {
        "campo": "description",
        "tipo": "VARCHAR",
        "tamanho": 100,
        "nullable": False
    },

    "valorunitario": {
        "campo": "valor_unitario",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "valortotalantesinventario": {
        "campo": "valor_total_antes_inventario",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "saldoanterior": {
        "campo": "saldo_anterior",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "frozen": {
        "campo": "frozen",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "contagem1": {
        "campo": "contagem_1",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "delta1": {
        "campo": "delta_1",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "justfiscalsemgrn1": {
        "campo": "just_fiscal_sem_grn1",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "justretira": {
        "campo": "just_retira",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": True
    },

    "justemergencial": {
        "campo": "just_emergencial",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "sobrantereclamacaocliente": {
        "campo": "sobrante_reclamacao_cliente",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": True
    },

    "delta2": {
        "campo": "delta_2",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "divergenciavalorunitario": {
        "campo": "divergencia_valor_unitario",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": True
    },

    "contagem2": {
        "campo": "contagem_2",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": True
    },

    "comparativocontagem1e2": {
        "campo": "comparativo_contagem_1_2",
        "tipo": "BOOLEAN",
        "nullable": False
    },

    "contagem3": {
        "campo": "contagem_3",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": True
    },

    "comparativocontagem12e3": {
        "campo": "comparativo_contagem_1_2_3",
        "tipo": "BOOLEAN",
        "nullable": True
    },

    "deltafinal": {
        "campo": "delta_final",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": True
    },

    "valorajuste": {
        "campo": "valor_ajuste",
        "tipo": "DECIMAL",
        "precisao": 15,
        "escala": 6,
        "nullable": False
    },

    "negocio": {
        "campo": "negocio",
        "tipo": "VARCHAR",
        "tamanho": 50,
        "nullable": True
    }

}


# ==========================================================
# CAMPOS MYSQL
# ==========================================================

CAMPOS_INSERT = [
    config["campo"]
    for config in ESTRUTURA_INVENTARIO.values()
]



# ==========================================================
# TELA
# ==========================================================

@inventario_rp.get("/importacao/", response_class=HTMLResponse)
async def tela_importacao(request: Request):

    return templates.TemplateResponse(
        "inventario/importar.html",
        {
            "request": request,
            "titulo": "Importação de Inventário"
        }
    )


# ==========================================================
# ANALISAR ARQUIVO ENVIADO PELO USUÁRIO
# ==========================================================

@inventario_rp.post("/analisar-arquivo")
async def analisar_arquivo_inventario( arquivo: UploadFile = File(...)):

    limpar_analises_expiradas(ARQUIVOS_ANALISADOS)

    if not arquivo.filename:
        raise HTTPException(
            status_code=400,
            detail="Nenhum arquivo foi selecionado."
        )

    if not arquivo.filename.lower().endswith(".xlsx"):
        raise HTTPException(
            status_code=400,
            detail="Selecione um arquivo Excel no formato .xlsx."
        )

    token = str(uuid.uuid4())

    caminho = PASTA_TEMPORARIA / f"{token}.xlsx"

    tamanho = 0

    try:

        # --------------------------------------------------
        # SALVA ARQUIVO TEMPORARIAMENTE
        # --------------------------------------------------

        with open(caminho, "wb") as destino:

            while True:

                conteudo = await arquivo.read(1024 * 1024)

                if not conteudo:
                    break

                tamanho += len(conteudo)

                if tamanho > TAMANHO_MAXIMO_ARQUIVO:

                    raise HTTPException(
                        status_code=413,
                        detail="Arquivo excede o limite de 50 MB."
                    )

                destino.write(conteudo)

        if tamanho == 0:

            raise HTTPException(
                status_code=400,
                detail="O arquivo enviado está vazio."
            )

        # --------------------------------------------------
        # ANALISA PLANILHA
        # --------------------------------------------------

        analise = analisar_planilha(caminho)

        # --------------------------------------------------
        # PREPARA RESPOSTA
        # --------------------------------------------------

        dados_resposta = {
            chave: valor
            for chave, valor in analise.items()
            if chave != "_registros"
        }

        # A prévia agora é gerada diretamente
        # pela função analisar_planilha()

        dados_resposta["amostra_registros"] = (
            analise.get("amostra_registros", [])
        )

        dados_resposta["total_amostra"] = (
            analise.get("total_amostra", 0)
        )

        # --------------------------------------------------
        # VERIFICA RESULTADO
        # --------------------------------------------------

        if analise["status"] != "aprovado":

            caminho.unlink(missing_ok=True)

            return {
                **dados_resposta,
                "token": None,
                "mensagem": "A planilha possui inconsistências. Verifique os detalhes apresentados."
            }

        # --------------------------------------------------
        # GUARDA ARQUIVO PARA IMPORTAÇÃO
        # --------------------------------------------------

        ARQUIVOS_ANALISADOS[token] = {

            "caminho": str(caminho),

            "criado_em": time.time(),

            "nome_original": arquivo.filename

        }

        # --------------------------------------------------
        # RETORNO
        # --------------------------------------------------

        return {

            **dados_resposta,

            "token": token,

            "mensagem": "Planilha analisada e aprovada. Pronta para importação."

        }

    except HTTPException:

        caminho.unlink(missing_ok=True)

        raise

    except Exception as erro:

        caminho.unlink(missing_ok=True)

        raise HTTPException(
            status_code=500,
            detail=f"Erro ao receber planilha: {str(erro)}"
        )

    finally:

        await arquivo.close()


# ==========================================================
# IMPORTAR INVENTÁRIO
# ==========================================================


@inventario_rp.post("/importar")
def importar_inventario(
    payload: ImportacaoInventarioRequest,
    request: Request,
    db: Session = Depends(get_db)
):

    if not payload.confirmar:

        raise HTTPException(
            status_code=400,
            detail="Confirme a importação antes de continuar."
        )

    # --------------------------------------------------
    # 1. LIMPA ANÁLISES EXPIRADAS
    # --------------------------------------------------

    limpar_analises_expiradas(ARQUIVOS_ANALISADOS)

    dados_arquivo = ARQUIVOS_ANALISADOS.get(payload.token)

    if not dados_arquivo:

        raise HTTPException(
            status_code=404,
            detail="Análise não encontrada ou expirada. Envie a planilha novamente."
        )

    caminho = Path(dados_arquivo["caminho"])

    if not caminho.is_file():

        ARQUIVOS_ANALISADOS.pop(payload.token, None)

        raise HTTPException(
            status_code=404,
            detail="Arquivo temporário não encontrado. Envie a planilha novamente."
        )

    try:

        # --------------------------------------------------
        # 2. REVALIDA O MESMO ARQUIVO
        # --------------------------------------------------

        analise = analisar_planilha(caminho)

        if analise["status"] != "aprovado":

            raise HTTPException(
                status_code=400,
                detail={
                    "mensagem": "A planilha apresenta inconsistências.",
                    "resumo": analise["resumo"],
                    "erros": analise["erros"],
                    "duplicados": analise["duplicados_detalhes"]
                }
            )

        registros = analise["_registros"]

        if not registros:

            raise HTTPException(
                status_code=400,
                detail="Não existem registros para importar."
            )

        # --------------------------------------------------
        # 3. VERIFICA SE PN JÁ EXISTE NO MYSQL
        # --------------------------------------------------

        existentes = set()

        resultado = db.execute(
            text("""
                SELECT pn
                FROM inventario
            """)
        )

        for linha in resultado:

            existentes.add(
                str(linha.pn)
            )

        conflitos = []

        for registro in registros:

            identificador = str(registro["pn"])

            if identificador in existentes:

                conflitos.append({

                    "pn": registro["pn"]

                })

                if len(conflitos) >= 100:
                    break

        if conflitos:

            raise HTTPException(
                status_code=409,
                detail={
                    "mensagem": (
                        "A importação foi bloqueada porque já existem "
                        "registros com o mesmo PN no banco."
                    ),
                    "quantidade_exemplos": len(conflitos),
                    "conflitos": conflitos
                }
            )

        # --------------------------------------------------
        # 4. PREPARA INSERT
        # IMPORTA SOMENTE OS 8 CAMPOS
        # --------------------------------------------------

        sql_insert = text("""
            INSERT INTO inventario (

                pn,
                position,
                position_aux,
                description,

                valor_unitario,
                valor_total_antes_inventario,

                saldo_anterior,
                frozen,
                criado_em

            )
            VALUES (

                :pn,
                :position,
                :position_aux,
                :description,

                :valor_unitario,
                :valor_total_antes_inventario,

                :saldo_anterior,
                :frozen,                
                NOW()

            )
        """)

        # --------------------------------------------------
        # 5. INSERE EM LOTES
        # --------------------------------------------------

        total_importado = 0

        for inicio in range(
            0,
            len(registros),
            TAMANHO_LOTE
        ):

            lote_original = registros[
                inicio:inicio + TAMANHO_LOTE
            ]

            lote = []

            for registro in lote_original:

                lote.append({

                    "pn": registro.get("pn"),

                    "position": registro.get("position"),

                    "position_aux": registro.get("position_aux"),

                    "description": registro.get("description"),

                    "valor_unitario": registro.get("valor_unitario"),

                    "valor_total_antes_inventario": registro.get(
                        "valor_total_antes_inventario"
                    ),

                    "saldo_anterior": registro.get("saldo_anterior"),

                    "frozen": registro.get("frozen")

                })

            db.execute(
                sql_insert,
                lote
            )

            total_importado += len(lote)

            print(
                f"[INVENTARIO] Lote processado: "
                f"{total_importado}/{len(registros)}"
            )

        # --------------------------------------------------
        # 6. COMMIT
        # --------------------------------------------------

        db.commit()

        # --------------------------------------------------
        # 7. REGISTRO DE MOVIMENTAÇÃO
        # --------------------------------------------------

        request.state.movlog = {

            "operacao": "importacao_inventario",

            "arquivo": dados_arquivo["nome_original"],

            "inserts": total_importado,

            "updates": 0,

            "total": total_importado

        }

        # --------------------------------------------------
        # 8. REMOVE ARQUIVO TEMPORÁRIO
        # --------------------------------------------------

        ARQUIVOS_ANALISADOS.pop(
            payload.token,
            None
        )

        try:

            caminho.unlink(missing_ok=True)

            print(
                "[INVENTARIO] Arquivo temporário removido:",
                caminho
            )

        except OSError as erro_limpeza:

            print(
                "[INVENTARIO] Não foi possível remover "
                "o arquivo temporário:",
                erro_limpeza
            )

        # --------------------------------------------------
        # 9. RESPOSTA
        # --------------------------------------------------

        return {
            "status": "OK",
            "mensagem": "Inventário importado com sucesso!",
            "arquivo": dados_arquivo["nome_original"],
            "total_importados": total_importado,
            "inseridos": total_importado,
            "atualizados": 0,
            "duplicidades_na_planilha": analise["resumo"]["duplicados"]
        }

    except HTTPException:

        db.rollback()

        raise


    except Exception as erro:

        import traceback

        db.rollback()

        print("\n")
        print("=" * 80)
        print("[INVENTARIO] ERRO NA IMPORTAÇÃO")
        print("=" * 80)
        traceback.print_exc()
        print("=" * 80)

        raise HTTPException(
            status_code=500, detail={ "mensagem": "Erro ao importar inventário.", "erro": str(erro) }
        )

# @inventario_rp.post("/importar")
# def importar_inventario(
#     payload: ImportacaoInventarioRequest,
#     request: Request,
#     db: Session = Depends(get_db)
# ):
#
#     if not payload.confirmar:
#
#         raise HTTPException(
#             status_code=400,
#             detail="Confirme a importação antes de continuar."
#         )
#
#     # --------------------------------------------------
#     # 1. LIMPA ANÁLISES EXPIRADAS
#     # --------------------------------------------------
#
#     limpar_analises_expiradas(ARQUIVOS_ANALISADOS)
#
#     dados_arquivo = ARQUIVOS_ANALISADOS.get(payload.token)
#
#     if not dados_arquivo:
#
#         raise HTTPException(
#             status_code=404,
#             detail="Análise não encontrada ou expirada. Envie a planilha novamente."
#         )
#
#     caminho = Path(dados_arquivo["caminho"])
#
#     if not caminho.is_file():
#
#         ARQUIVOS_ANALISADOS.pop(payload.token, None)
#
#         raise HTTPException(
#             status_code=404,
#             detail="Arquivo temporário não encontrado. Envie a planilha novamente."
#         )
#
#     try:
#
#         # --------------------------------------------------
#         # 2. REVALIDA O MESMO ARQUIVO
#         # --------------------------------------------------
#
#         analise = analisar_planilha(caminho)
#
#         if analise["status"] != "aprovado":
#
#             raise HTTPException(
#                 status_code=400,
#                 detail={
#                     "mensagem": "A planilha apresenta inconsistências.",
#                     "resumo": analise["resumo"],
#                     "erros": analise["erros"],
#                     "duplicados": analise["duplicados_detalhes"]
#                 }
#             )
#
#         registros = analise["_registros"]
#
#         if not registros:
#
#             raise HTTPException(
#                 status_code=400,
#                 detail="Não existem registros para importar."
#             )
#
#         # --------------------------------------------------
#         # 3. VERIFICA SE PN + POSITION JÁ EXISTEM NO MYSQL
#         # --------------------------------------------------
#         #
#         # IMPORTANTE:
#         # Esta verificação consulta somente os registros
#         # que já estavam no banco antes da importação.
#         #
#         # Não bloqueia duplicidades existentes dentro
#         # da própria planilha.
#         #
#         # --------------------------------------------------
#
#         existentes = set()
#
#         resultado = db.execute(
#             text("""
#                 SELECT pn, position
#                 FROM inventario
#             """)
#         )
#
#         for linha in resultado:
#
#             existentes.add(
#                 (
#                     str(linha.pn)
#                     # ,str(linha.position)
#                 )
#             )
#
#         conflitos = []
#
#         for registro in registros:
#
#             identificador = (
#                 str(registro["pn"])
#                 # ,str(registro["position"])
#             )
#
#             if identificador in existentes:
#
#                 conflitos.append({
#
#                     "pn": registro["pn"]
#
#                     # ,"position": registro["position"]
#
#                 })
#
#                 if len(conflitos) >= 100:
#                     break
#
#         if conflitos:
#
#             raise HTTPException(
#                 status_code=409,
#                 detail={
#                     "mensagem": (
#                         "A importação foi bloqueada porque já existem "
#                         "registros com o mesmo PN + Position no banco."
#                     ),
#                     "quantidade_exemplos": len(conflitos),
#                     "conflitos": conflitos
#                 }
#             )
#
#         # --------------------------------------------------
#         # 4. PREPARA INSERT
#         # --------------------------------------------------
#
#         sql_insert = text("""
#             INSERT INTO inventario (
#
#                 pn,
#                 position,
#                 position_aux,
#                 description,
#
#                 valor_unitario,
#                 valor_total_antes_inventario,
#
#                 saldo_anterior,
#                 frozen,
#
#                 contagem_1,
#                 delta_1,
#
#                 just_fiscal_sem_grn1,
#                 just_retira,
#                 just_emergencial,
#
#                 sobrante_reclamacao_cliente,
#
#                 delta_2,
#                 divergencia_valor_unitario,
#
#                 contagem_2,
#                 comparativo_contagem_1_2,
#
#                 contagem_3,
#                 comparativo_contagem_1_2_3,
#
#                 delta_final,
#                 valor_ajuste,
#
#                 negocio
#
#             )
#             VALUES (
#
#                 :pn,
#                 :position,
#                 :position_aux,
#                 :description,
#
#                 :valor_unitario,
#                 :valor_total_antes_inventario,
#
#                 :saldo_anterior,
#                 :frozen,
#
#                 :contagem_1,
#                 :delta_1,
#
#                 :just_fiscal_sem_grn1,
#                 :just_retira,
#                 :just_emergencial,
#
#                 :sobrante_reclamacao_cliente,
#
#                 :delta_2,
#                 :divergencia_valor_unitario,
#
#                 :contagem_2,
#                 :comparativo_contagem_1_2,
#
#                 :contagem_3,
#                 :comparativo_contagem_1_2_3,
#
#                 :delta_final,
#                 :valor_ajuste,
#
#                 :negocio
#
#             )
#         """)
#
#         # --------------------------------------------------
#         # 5. INSERE EM LOTES
#         # --------------------------------------------------
#
#         total_importado = 0
#
#         for inicio in range(
#             0,
#             len(registros),
#             TAMANHO_LOTE
#         ):
#
#             lote = registros[
#                 inicio:inicio + TAMANHO_LOTE
#             ]
#
#             db.execute(
#                 sql_insert,
#                 lote
#             )
#
#             total_importado += len(lote)
#
#             print(
#                 f"[INVENTARIO] Lote processado: "
#                 f"{total_importado}/{len(registros)}"
#             )
#
#         # --------------------------------------------------
#         # 6. COMMIT
#         # --------------------------------------------------
#
#         db.commit()
#
#         # --------------------------------------------------
#         # 7. REGISTRO DE MOVIMENTAÇÃO
#         # --------------------------------------------------
#
#         request.state.movlog = {
#
#             "operacao": "importacao_inventario",
#
#             "arquivo": dados_arquivo["nome_original"],
#
#             "inserts": total_importado,
#
#             "updates": 0,
#
#             "total": total_importado
#
#         }
#
#         # --------------------------------------------------
#         # 8. REMOVE ARQUIVO TEMPORÁRIO
#         # --------------------------------------------------
#
#         ARQUIVOS_ANALISADOS.pop(
#             payload.token,
#             None
#         )
#
#         try:
#
#             caminho.unlink(missing_ok=True)
#
#             print(
#                 "[INVENTARIO] Arquivo temporário removido:",
#                 caminho
#             )
#
#         except OSError as erro_limpeza:
#
#             print(
#                 "[INVENTARIO] Não foi possível remover "
#                 "o arquivo temporário:",
#                 erro_limpeza
#             )
#
#         # --------------------------------------------------
#         # 9. RESPOSTA
#         # --------------------------------------------------
#
#         return {
#
#             "status": "OK",
#
#             "mensagem": "Inventário importado com sucesso!",
#
#             "arquivo": dados_arquivo["nome_original"],
#
#             "inseridos": total_importado,
#
#             "atualizados": 0,
#
#             "duplicidades_na_planilha": analise["resumo"]["duplicados"]
#
#         }
#
#     except HTTPException:
#
#         db.rollback()
#
#         raise
#
#     except Exception as erro:
#
#         db.rollback()
#
#         print(
#             "[INVENTARIO] ERRO NA IMPORTAÇÃO:",
#             str(erro)
#         )
#
#         raise HTTPException(
#             status_code=500,
#             detail={
#                 "mensagem": "Erro ao importar inventário.",
#                 "erro": str(erro)
#             }
#         )

# ==========================================================
# ATUALIZAR INVENTÁRIO
# ==========================================================

@inventario_rp.post("/atualizar")
def atualizar_inventario( payload: dict, db: Session = Depends(get_db)):

    try:

        # --------------------------------------------------
        # VALIDA CONFIRMAÇÃO
        # --------------------------------------------------

        if not payload.get("confirmar"):

            raise HTTPException(
                status_code=400,
                detail="Atualização não confirmada."
            )

        token = payload.get("token")

        if not token:

            raise HTTPException(
                status_code=400,
                detail="Token da análise não informado."
            )

        # --------------------------------------------------
        # LIMPA ANÁLISES EXPIRADAS
        # --------------------------------------------------

        limpar_analises_expiradas(ARQUIVOS_ANALISADOS)

        # --------------------------------------------------
        # LOCALIZA ARQUIVO ANALISADO
        # --------------------------------------------------

        dados_arquivo = ARQUIVOS_ANALISADOS.get(token)

        if not dados_arquivo:

            raise HTTPException(
                status_code=404,
                detail="Análise não encontrada ou expirada. Envie o arquivo novamente."
            )

        caminho = Path(dados_arquivo["caminho"])

        if not caminho.is_file():

            raise HTTPException(
                status_code=404,
                detail="Arquivo da análise não encontrado."
            )

        # --------------------------------------------------
        # REANALISA PLANILHA
        # --------------------------------------------------

        analise = analisar_planilha_atualizacao(caminho)

        if analise["status"] != "aprovado":

            raise HTTPException(
                status_code=400,
                detail="A planilha possui inconsistências. Corrija antes de atualizar."
            )

        registros = analise["_registros"]

        # --------------------------------------------------
        # SQL DE ATUALIZAÇÃO
        # --------------------------------------------------

        sql_atualizar = text("""
            UPDATE inventario
            SET
                contagem_1 = COALESCE(:contagem_1, contagem_1),
                contagem_2 = COALESCE(:contagem_2, contagem_2),
                contagem_3 = COALESCE(:contagem_3, contagem_3),
                 data_atualizacao = CURRENT_TIMESTAMP
            WHERE pn = :pn
                
        """)
        # AND         position =:position
        # --------------------------------------------------
        # PREPARA REGISTROS
        # --------------------------------------------------

        registros_atualizacao = []

        registros_sem_contagem = 0

        for registro in registros:

            pn = registro.get("pn")

            position = registro.get("position")

            if not pn or not position:
                continue

            contagem_1 = registro.get("contagem_1")
            contagem_2 = registro.get("contagem_2")
            contagem_3 = registro.get("contagem_3")

            # Não envia registros sem nenhuma contagem.
            if (
                contagem_1 is None
                and contagem_2 is None
                and contagem_3 is None
            ):

                registros_sem_contagem += 1

                continue

            registros_atualizacao.append({

                "pn": pn,

                # "position": position,

                "contagem_1": contagem_1,

                "contagem_2": contagem_2,

                "contagem_3": contagem_3

            })

        # --------------------------------------------------
        # EXECUTA ATUALIZAÇÃO
        # --------------------------------------------------

        if not registros_atualizacao:

            raise HTTPException(
                status_code=400,
                detail="Nenhuma contagem preenchida foi encontrada na planilha."
            )

        resultado = db.execute(
            sql_atualizar,
            registros_atualizacao
        )

        db.commit()

        # --------------------------------------------------
        # FINALIZA ANÁLISE
        # --------------------------------------------------

        total_processado = len(registros_atualizacao)

        total_alterado = max(resultado.rowcount, 0)

        # Remove token utilizado.
        ARQUIVOS_ANALISADOS.pop(token, None)

        # Remove arquivo temporário.
        try:

            caminho.unlink(missing_ok=True)

        except OSError as erro:

            print(
                f"[INVENTARIO] Não foi possível remover arquivo: {erro}"
            )

        # --------------------------------------------------
        # RETORNO
        # --------------------------------------------------

        print("\n========== ATUALIZAÇÃO DO INVENTÁRIO ==========")

        print("Registros processados:", total_processado)

        print("Registros afetados:", total_alterado)

        print("Registros sem contagem:", registros_sem_contagem)

        print("===============================================\n")

        return {

            "status": "sucesso",

            "mensagem": "Atualização do inventário concluída.",

            "total_registros": len(registros),

            "registros_processados": total_processado,

            "registros_afetados": total_alterado,

            "registros_sem_contagem": registros_sem_contagem

        }

    except HTTPException:

        db.rollback()

        raise

    except Exception as erro:

        db.rollback()

        print(
            f"[INVENTARIO] Erro ao atualizar inventário: {erro}"
        )

        raise HTTPException(
            status_code=500,
            detail=f"Erro ao atualizar inventário: {str(erro)}"
        )

@inventario_rp.post("/analisar-atualizacao")
async def analisar_arquivo_atualizacao(
    arquivo: UploadFile = File(...)
):

    limpar_analises_expiradas(ARQUIVOS_ANALISADOS)

    if not arquivo.filename:
        raise HTTPException(
            status_code=400,
            detail="Nenhum arquivo foi selecionado."
        )

    if not arquivo.filename.lower().endswith(".xlsx"):
        raise HTTPException(
            status_code=400,
            detail="Selecione um arquivo Excel no formato .xlsx."
        )

    token = str(uuid.uuid4())

    caminho = PASTA_TEMPORARIA / f"{token}.xlsx"

    tamanho = 0

    try:

        # --------------------------------------------------
        # SALVA ARQUIVO TEMPORARIAMENTE
        # --------------------------------------------------

        with open(caminho, "wb") as destino:

            while True:

                conteudo = await arquivo.read(1024 * 1024)

                if not conteudo:
                    break

                tamanho += len(conteudo)

                if tamanho > TAMANHO_MAXIMO_ARQUIVO:

                    raise HTTPException(
                        status_code=413,
                        detail="Arquivo excede o limite de 50 MB."
                    )

                destino.write(conteudo)

        if tamanho == 0:

            raise HTTPException(
                status_code=400,
                detail="O arquivo enviado está vazio."
            )

        # --------------------------------------------------
        # ANALISA PLANILHA DE ATUALIZAÇÃO
        # --------------------------------------------------

        analise = analisar_planilha_atualizacao(caminho)

        dados_resposta = {
            chave: valor
            for chave, valor in analise.items()
            if chave != "_registros"
        }

        # --------------------------------------------------
        # VERIFICA RESULTADO
        # --------------------------------------------------

        if analise["status"] != "aprovado":

            caminho.unlink(missing_ok=True)

            return {
                **dados_resposta,
                "token": None,
                "mensagem": (
                    "A planilha possui inconsistências. "
                    "Verifique os detalhes apresentados."
                )
            }

        # --------------------------------------------------
        # GUARDA ARQUIVO PARA ATUALIZAÇÃO
        # --------------------------------------------------

        ARQUIVOS_ANALISADOS[token] = {
            "caminho": str(caminho),
            "criado_em": time.time(),
            "nome_original": arquivo.filename
        }

        # --------------------------------------------------
        # RETORNO
        # --------------------------------------------------

        return {
            **dados_resposta,
            "token": token,
            "mensagem": (
                "Planilha analisada e aprovada. "
                "Pronta para atualização."
            )
        }

    except HTTPException:

        caminho.unlink(missing_ok=True)
        raise

    except Exception as erro:

        caminho.unlink(missing_ok=True)

        raise HTTPException(
            status_code=400,
            detail=f"Erro ao analisar planilha: {str(erro)}"
        )

    finally:

        await arquivo.close()



# ======================================================
# CONSULTA DOS RESULTADOS DO INVENTÁRIO
# ======================================================

@inventario_rp.get("/resultados")
def pagina_resultados_inventario(request: Request):

    return templates.TemplateResponse(
        "inventario/listar_inventario.html",
        {
            "request": request,
            "titulo": "Consulta de Inventário",
            "active_page": "resultados"
        }
    )


@inventario_rp.get("/resultados/dados")
def listar_resultados_inventario(
    pn: str = "",
    position: str = "",
    data_inicio: Optional[date] = None,
    data_fim: Optional[date] = None,
    pagina: int = Query(1, ge=1),
    limite: int = Query(10, ge=1, le=100),
    db: Session = Depends(get_db)
):

    try:

        filtros = []
        parametros = {}

        # =====================================
        # FILTRO PN
        # =====================================

        if pn.strip():

            filtros.append("i.pn LIKE :pn")
            parametros["pn"] = f"%{pn.strip()}%"

        # =====================================
        # FILTRO POSITION
        # =====================================

        if position.strip():

            filtros.append("i.position LIKE :position")
            parametros["position"] = f"%{position.strip()}%"

        hoje = date.today()

        if data_inicio is None and data_fim is None:
            data_inicio = date(
                hoje.year,
                hoje.month,
                1
            )

            proximo_mes = (
                date(hoje.year + 1, 1, 1)
                if hoje.month == 12
                else date(hoje.year, hoje.month + 1, 1)
            )

            data_fim = proximo_mes - timedelta(days=1)

        # =====================================
        # FILTRO DATA INICIAL
        # =====================================

        if data_inicio:
            filtros.append("i.data_atualizacao >= :data_inicio")
            parametros["data_inicio"] = data_inicio

        # =====================================
        # FILTRO DATA FINAL
        # =====================================

        if data_fim:
            filtros.append("i.data_atualizacao < :data_fim")
            parametros["data_fim"] = data_fim + timedelta(days=1)

        where_sql = ""

        if filtros:
            where_sql = "WHERE " + " AND ".join(filtros)

        # =====================================
        # TOTAL CADASTRADO
        # =====================================

        sql_total = text("""
            SELECT COUNT(*) AS total
            FROM inventario
        """)

        total_cadastrados = db.execute(
            sql_total
        ).scalar() or 0

        # =====================================
        # TOTAL ENCONTRADO
        # =====================================

        sql_quantidade = text(f"""
            SELECT COUNT(*) AS total
            FROM inventario i
            {where_sql}
        """)

        total_registros = db.execute(
            sql_quantidade,
            parametros
        ).scalar() or 0

        # =====================================
        # PAGINAÇÃO
        # =====================================

        offset = (pagina - 1) * limite

        parametros["limite"] = limite
        parametros["offset"] = offset

        # =====================================
        # CONSULTA
        # =====================================

        sql_dados = text(f"""
            SELECT
                i.id,
                i.pn,
                i.position,
                i.position_aux,
                i.description,

                i.valor_unitario,
                i.valor_total_antes_inventario,

                i.saldo_anterior,
                i.frozen,

                i.contagem_1,
                i.delta_1,

                i.just_fiscal_sem_grn1,
                i.just_retira,
                i.just_emergencial,
                i.sobrante_reclamacao_cliente,

                i.delta_2,
                i.divergencia_valor_unitario,
                i.contagem_2,

                i.comparativo_contagem_1_2,

                i.contagem_3,
                i.comparativo_contagem_1_2_3,

                i.delta_final,
                i.valor_ajuste,

                i.item_group,
                i.negocio,

                i.criado_em,
                i.data_atualizacao

            FROM inventario i

            {where_sql}

            ORDER BY
                i.data_atualizacao IS NULL ASC,
                i.data_atualizacao DESC,
                i.id DESC

            LIMIT :limite OFFSET :offset
        """)

        resultado = db.execute(
            sql_dados,
            parametros
        )

        registros = [
            dict(row._mapping)
            for row in resultado.fetchall()
        ]

        # =====================================
        # FORMATAÇÃO DOS VALORES DECIMAIS
        # =====================================

        campos_numericos = [
            "valor_unitario",
            "valor_total_antes_inventario",
            "saldo_anterior",
            "frozen",
            "contagem_1",
            "delta_1",
            "just_fiscal_sem_grn1",
            "just_retira",
            "just_emergencial",
            "sobrante_reclamacao_cliente",
            "delta_2",
            "divergencia_valor_unitario",
            "contagem_2",
            "contagem_3",
            "delta_final",
            "valor_ajuste"
        ]

        # =====================================
        # FORMATAÇÃO DOS CAMPOS BOOLEANOS
        # =====================================

        campos_booleanos = [
            "comparativo_contagem_1_2",
            "comparativo_contagem_1_2_3"
        ]

        for registro in registros:

            # Todos os campos DECIMAL com 6 casas
            for campo in campos_numericos:
                registro[campo] = formatar_valor_br(
                    registro.get(campo),
                    casas_decimais=6
                )

            # Campos BOOLEAN
            for campo in campos_booleanos:
                registro[campo] = formatar_booleano(
                    registro.get(campo)
                )

        # =====================================
        # TOTAL DE PÁGINAS
        # =====================================

        total_paginas = (
            (total_registros + limite - 1) // limite
        )

        # =====================================
        # RESPOSTA
        # =====================================

        return {
            "status": "sucesso",
            "total_cadastrados": total_cadastrados,
            "total_registros": total_registros,
            "pagina": pagina,
            "limite": limite,
            "total_paginas": total_paginas,
            "filtros_aplicados": {
                "pn": pn,
                "position": position,
                "data_inicio": data_inicio.isoformat() if data_inicio else None,
                "data_fim": data_fim.isoformat() if data_fim else None
            },
            "registros": registros
        }

    except Exception as e:

        print(
            f"[INVENTARIO] Erro ao consultar resultados: {e}"
        )

        raise HTTPException(
            status_code=500,
            detail="Erro ao consultar os registros do inventário."
        )

@inventario_rp.get("/excel/exportar")
def exportar_resultados_inventario(
    pn: str = "",
    position: str = "",
    data_inicio: Optional[date] = None,
    data_fim: Optional[date] = None,
    db: Session = Depends(get_db)
):
    try:

        # --------------------------------------------------
        # NORMALIZAÇÃO DOS FILTROS
        # --------------------------------------------------

        pn = (pn or "").strip()
        position = (position or "").strip()

        filtros = []
        parametros = {}

        if pn:
            filtros.append("i.pn LIKE :pn")
            parametros["pn"] = f"%{pn}%"

        if position:
            filtros.append("i.position LIKE :position")
            parametros["position"] = f"%{position}%"

        if data_inicio:
            filtros.append("i.criado_em >= :data_inicio")
            parametros["data_inicio"] = data_inicio

        if data_fim:
            filtros.append("i.criado_em < :data_fim")
            parametros["data_fim"] = data_fim + timedelta(days=1)

        where_sql = ""

        if filtros:
            where_sql = "WHERE " + " AND ".join(filtros)

        # --------------------------------------------------
        # LOG DOS FILTROS
        # --------------------------------------------------

        print("\n[INVENTARIO] Iniciando exportação Excel")

        print("[INVENTARIO] Filtros:")
        print(f"PN: {pn}")
        print(f"Position: {position}")
        print(f"Data início: {data_inicio}")
        print(f"Data fim: {data_fim}")

        # --------------------------------------------------
        # CONTAGEM TOTAL NO BANCO
        # --------------------------------------------------

        sql_count = text(f"""
            SELECT COUNT(*)
            FROM inventario i
            {where_sql}
        """)

        total_banco = db.execute(
            sql_count,
            parametros
        ).scalar()

        total_banco = total_banco or 0

        print(
            f"[INVENTARIO] Total encontrado no banco: {total_banco}"
        )

        # --------------------------------------------------
        # CONSULTA DOS REGISTROS
        # --------------------------------------------------

        sql = text(f"""
            SELECT
                i.id,
                i.pn,
                i.position,
                i.position_aux,
                i.description,
                i.valor_unitario,
                i.valor_total_antes_inventario,
                i.saldo_anterior,
                i.frozen,
                i.contagem_1,
                i.delta_1,
                i.just_fiscal_sem_grn1,
                i.just_retira,
                i.just_emergencial,
                i.sobrante_reclamacao_cliente,
                i.delta_2,
                i.divergencia_valor_unitario,
                i.contagem_2,
                i.comparativo_contagem_1_2,
                i.contagem_3,
                i.comparativo_contagem_1_2_3,
                i.delta_final,
                i.valor_ajuste,
                i.item_group,
                i.negocio,
                i.criado_em,
                i.data_atualizacao

            FROM inventario i

            {where_sql}

            ORDER BY i.pn
        """)

        resultado = db.execute(sql, parametros)

        registros = resultado.fetchall()

        total_recuperado = len(registros)

        print(
            f"[INVENTARIO] Total recuperado pela consulta: "
            f"{total_recuperado}"
        )

        # --------------------------------------------------
        # CRIAÇÃO DO EXCEL
        # --------------------------------------------------

        wb = Workbook()

        ws = wb.active
        ws.title = "Inventário"

        # --------------------------------------------------
        # CABEÇALHOS
        # --------------------------------------------------

        cabecalhos = [
            "ID",
            "PN",
            "Position",
            "Position Aux",
            "Description",
            "Valor Unitário",
            "Valor Total Antes Inventário",
            "Saldo Anterior",
            "Frozen",
            "Contagem 1",
            "Delta 1",
            "Just Fiscal sem GRN 1",
            "Just Retira",
            "Just Emergencial",
            "Sobrante Reclamação Cliente",
            "Delta 2",
            "Divergência Valor Unitário",
            "Contagem 2",
            "Comparativo 1 x 2",
            "Contagem 3",
            "Comparativo 1 x 2 x 3",
            "Delta Final",
            "Valor Ajuste",
            "Item Group",
            "Negócio",
            "Data de Criação",
            "Última Atualização"
        ]

        ws.append(cabecalhos)

        # --------------------------------------------------
        # ORDEM DOS CAMPOS
        # --------------------------------------------------

        ordem_campos = [
            "id",
            "pn",
            "position",
            "position_aux",
            "description",
            "valor_unitario",
            "valor_total_antes_inventario",
            "saldo_anterior",
            "frozen",
            "contagem_1",
            "delta_1",
            "just_fiscal_sem_grn1",
            "just_retira",
            "just_emergencial",
            "sobrante_reclamacao_cliente",
            "delta_2",
            "divergencia_valor_unitario",
            "contagem_2",
            "comparativo_contagem_1_2",
            "contagem_3",
            "comparativo_contagem_1_2_3",
            "delta_final",
            "valor_ajuste",
            "item_group",
            "negocio",
            "criado_em",
            "data_atualizacao"
        ]

        # --------------------------------------------------
        # ESTILO DO CABEÇALHO
        # --------------------------------------------------

        for celula in ws[1]:

            celula.font = Font(
                bold=True,
                color="FFFFFF"
            )

            celula.fill = PatternFill(
                fill_type="solid",
                fgColor="1F4E78"
            )

            celula.alignment = Alignment(
                horizontal="center",
                vertical="center"
            )

        ws.row_dimensions[1].height = 25

        # --------------------------------------------------
        # CAMPOS DECIMAIS
        # --------------------------------------------------

        campos_decimais = [
            "valor_unitario",
            "valor_total_antes_inventario",
            "saldo_anterior",
            "frozen",
            "contagem_1",
            "delta_1",
            "just_fiscal_sem_grn1",
            "just_retira",
            "just_emergencial",
            "sobrante_reclamacao_cliente",
            "delta_2",
            "divergencia_valor_unitario",
            "contagem_2",
            "contagem_3",
            "delta_final",
            "valor_ajuste"
        ]

        indices_decimais = [
            ordem_campos.index(campo) + 1
            for campo in campos_decimais
        ]

        # --------------------------------------------------
        # CAMPOS BOOLEANOS
        # --------------------------------------------------

        campos_booleanos = [
            "comparativo_contagem_1_2",
            "comparativo_contagem_1_2_3"
        ]

        # --------------------------------------------------
        # EXPORTAÇÃO DOS REGISTROS
        # --------------------------------------------------

        total_excel = 0

        for registro in registros:

            registro = dict(registro._mapping)

            valores = []

            for campo in ordem_campos:

                valor = registro.get(campo)

                # ------------------------------------------
                # TRATAMENTO DOS BOOLEANOS
                # ------------------------------------------

                if campo in campos_booleanos:

                    if valor is None:
                        valor = "--"

                    else:
                        valor = "Sim" if bool(valor) else "Não"

                valores.append(valor)

            ws.append(valores)

            total_excel += 1

        # --------------------------------------------------
        # FORMATAÇÃO DOS VALORES
        # --------------------------------------------------

        for linha in ws.iter_rows(min_row=2):

            # Formatação decimal
            for indice in indices_decimais:

                celula = linha[indice - 1]

                if celula.value is not None:

                    celula.number_format = '#,##0.000000'

            # Formatação das datas
            for indice in [26, 27]:

                celula = linha[indice - 1]

                if celula.value is not None:

                    celula.number_format = 'dd/mm/yyyy hh:mm:ss'

        # --------------------------------------------------
        # LARGURA DAS COLUNAS
        # --------------------------------------------------

        larguras = {
            "A": 10,
            "B": 18,
            "C": 14,
            "D": 22,
            "E": 45,
            "F": 18,
            "G": 25,
            "H": 18,
            "I": 15,
            "J": 18,
            "K": 18,
            "L": 24,
            "M": 18,
            "N": 22,
            "O": 30,
            "P": 18,
            "Q": 25,
            "R": 18,
            "S": 20,
            "T": 18,
            "U": 25,
            "V": 18,
            "W": 18,
            "X": 15,
            "Y": 25,
            "Z": 22,
            "AA": 25
        }

        for coluna, largura in larguras.items():

            ws.column_dimensions[coluna].width = largura

        # --------------------------------------------------
        # CONFIGURAÇÕES DA PLANILHA
        # --------------------------------------------------

        ws.freeze_panes = "A2"

        ws.auto_filter.ref = ws.dimensions

        ws.sheet_view.showGridLines = False

        # --------------------------------------------------
        # CONFERÊNCIA DA EXPORTAÇÃO
        # --------------------------------------------------

        total_linhas_planilha = ws.max_row - 1

        print("\n[INVENTARIO] Resultado da exportação:")
        print(f"Total no banco: {total_banco}")
        print(f"Total recuperado: {total_recuperado}")
        print(f"Total exportado: {total_excel}")
        print(f"Linhas no Excel: {total_linhas_planilha}")

        if total_banco != total_excel:

            print(
                "[INVENTARIO] ATENÇÃO: "
                "A quantidade exportada é diferente "
                "da quantidade encontrada no banco."
            )

        else:

            print(
                "[INVENTARIO] Exportação concluída. "
                "Quantidade de registros conferida."
            )

        # --------------------------------------------------
        # GERAÇÃO DO ARQUIVO
        # --------------------------------------------------

        arquivo = BytesIO()

        wb.save(arquivo)

        arquivo.seek(0)

        # --------------------------------------------------
        # RETORNO DO ARQUIVO
        # --------------------------------------------------

        return StreamingResponse(
            arquivo,
            media_type=(
                "application/vnd.openxmlformats-officedocument."
                "spreadsheetml.sheet"
            ),
            headers={
                "Content-Disposition":
                    'attachment; filename="inventario.xlsx"'
            }
        )

    except Exception as e:

        print(
            f"[INVENTARIO] Erro ao exportar Excel: {str(e)}"
        )

        raise HTTPException(
            status_code=500,
            detail="Erro ao exportar os registros do inventário."
        )


# ======================================================
#  ANÁLISE DA PLANILHA - POR TIPO
# ======================================================


@inventario_rp.post("/analisar-atualizacao-por-tipo")
async def analisar_atualizacao(
    arquivo: UploadFile = File(...),
    tipo_atualizacao: str = Form(...),
    db: Session = Depends(get_db)
):

    workbook = None

    try:

        # --------------------------------------------------
        # VALIDAÇÃO DO TIPO
        # --------------------------------------------------

        if tipo_atualizacao not in CAMPOS_ATUALIZACAO:

            raise HTTPException(
                status_code=400,
                detail="Tipo de atualização inválido."
            )

        # --------------------------------------------------
        # VALIDAÇÃO DO ARQUIVO
        # --------------------------------------------------

        if not arquivo.filename or not arquivo.filename.lower().endswith(".xlsx"):

            raise HTTPException(
                status_code=400,
                detail="Envie um arquivo Excel no formato .xlsx."
            )

        conteudo = await arquivo.read()

        if not conteudo:

            raise HTTPException(
                status_code=400,
                detail="O arquivo enviado está vazio."
            )

        workbook = load_workbook(
            BytesIO(conteudo),
            read_only=True,
            data_only=True
        )

        # --------------------------------------------------
        # ESTRUTURAS
        # --------------------------------------------------

        quantidades_por_pn = {}
        linhas_por_pn = {}

        erros = []
        erros_bloqueantes = []

        pns_nao_encontrados = 0
        pns_multiplas_posicoes = 0

        nome_planilha = None

        # --------------------------------------------------
        # LOCALIZAR CABEÇALHO
        # --------------------------------------------------

        for worksheet in workbook.worksheets:

            linha_cabecalho = None
            coluna_pn = None
            coluna_quantidade = None

            for numero_linha, row in enumerate(
                worksheet.iter_rows(
                    min_row=1,
                    max_row=30,
                    values_only=True
                ),
                start=1
            ):

                cabecalhos = [
                    normalizar_cabecalho_atualizacao(valor)
                    for valor in row
                ]

                if "pn" in cabecalhos and "quantidade" in cabecalhos:

                    coluna_pn = cabecalhos.index("pn")
                    coluna_quantidade = cabecalhos.index("quantidade")

                    linha_cabecalho = numero_linha
                    nome_planilha = worksheet.title

                    break

            if linha_cabecalho is None:
                continue

            # --------------------------------------------------
            # PROCESSAR LINHAS
            # --------------------------------------------------

            for numero_linha, row in enumerate(
                worksheet.iter_rows(
                    min_row=linha_cabecalho + 1,
                    values_only=True
                ),
                start=linha_cabecalho + 1
            ):

                valor_pn = (
                    row[coluna_pn]
                    if coluna_pn < len(row)
                    else None
                )

                valor_quantidade = (
                    row[coluna_quantidade]
                    if coluna_quantidade < len(row)
                    else None
                )

                # Ignorar linha totalmente vazia

                if valor_vazio(valor_pn) and valor_vazio(valor_quantidade):
                    continue

                # --------------------------------------------------
                # VALIDAR PN
                # --------------------------------------------------

                pn = (
                    str(valor_pn).strip()
                    if not valor_vazio(valor_pn)
                    else ""
                )

                if not pn:

                    erro = {
                        "linha": numero_linha,
                        "pn": "",
                        "quantidade": str(valor_quantidade or ""),
                        "erro": "PN não informado."
                    }

                    erros.append(erro)
                    erros_bloqueantes.append(erro)

                    continue

                # --------------------------------------------------
                # VALIDAR QUANTIDADE
                # --------------------------------------------------

                try:

                    quantidade = converter_contagem_atualizacao(
                        valor_quantidade
                    )

                    if quantidade is None:
                        raise ValueError("Quantidade não informada.")

                except ValueError as exc:

                    erro = {
                        "linha": numero_linha,
                        "pn": pn,
                        "quantidade": str(valor_quantidade or ""),
                        "erro": str(exc)
                    }

                    erros.append(erro)
                    erros_bloqueantes.append(erro)

                    continue

                # --------------------------------------------------
                # AGRUPAR POR PN
                # --------------------------------------------------

                if pn not in quantidades_por_pn:

                    quantidades_por_pn[pn] = Decimal("0")
                    linhas_por_pn[pn] = []

                quantidades_por_pn[pn] += quantidade

                linhas_por_pn[pn].append({
                    "linha": numero_linha,
                    "quantidade": quantidade
                })

            # Considerar a primeira aba compatível

            break

        # --------------------------------------------------
        # VALIDAR PLANILHA
        # --------------------------------------------------

        if nome_planilha is None:

            raise HTTPException(
                status_code=400,
                detail=(
                    "Não foi encontrado o cabeçalho "
                    "PN e Quantidade na planilha."
                )
            )

        if not quantidades_por_pn:

            raise HTTPException(
                status_code=400,
                detail="Nenhum registro válido foi encontrado na planilha."
            )

        # --------------------------------------------------
        # CONSULTAR PNS NO INVENTÁRIO
        # --------------------------------------------------

        pns = list(quantidades_por_pn.keys())

        consulta = text("""
            SELECT
                pn,
                COUNT(*) AS ocorrencias
            FROM inventario
            WHERE pn IN :pns
            GROUP BY pn
        """).bindparams(
            bindparam("pns", expanding=True)
        )

        resultado_db = db.execute(
            consulta,
            {"pns": pns}
        ).mappings().all()

        ocorrencias_por_pn = {
            str(item["pn"]).strip(): int(item["ocorrencias"])
            for item in resultado_db
        }

        # --------------------------------------------------
        # CLASSIFICAR REGISTROS
        # --------------------------------------------------

        registros = []

        for pn, quantidade in quantidades_por_pn.items():

            ocorrencias = ocorrencias_por_pn.get(pn, 0)

            primeira_linha = linhas_por_pn[pn][0]["linha"]

            # --------------------------------------------------
            # PN NÃO ENCONTRADO
            # --------------------------------------------------

            if ocorrencias == 0:

                pns_nao_encontrados += 1

                erros.append({
                    "linha": primeira_linha,
                    "pn": pn,
                    "quantidade": float(quantidade),
                    "erro": "PN não encontrado no inventário."
                })

                continue

            # --------------------------------------------------
            # MÚLTIPLAS POSIÇÕES
            # --------------------------------------------------

            if ocorrencias > 1:

                pns_multiplas_posicoes += 1

                erro = {
                    "linha": primeira_linha,
                    "pn": pn,
                    "quantidade": float(quantidade),
                    "erro": (
                        f"PN encontrado em {ocorrencias} posições "
                        "no inventário. É necessário identificar "
                        "a posição correta."
                    )
                }

                erros.append(erro)
                erros_bloqueantes.append(erro)

                continue

            # --------------------------------------------------
            # REGISTRO VÁLIDO
            # --------------------------------------------------

            registros.append({
                "pn": pn,
                "quantidade": float(quantidade),
                "posicoes_encontradas": ocorrencias
            })

        # --------------------------------------------------
        # DEFINIR STATUS
        # --------------------------------------------------

        status = (
            "aprovado"
            if not erros_bloqueantes
            else "reprovado"
        )

        # --------------------------------------------------
        # GERAR TOKEN
        # --------------------------------------------------

        token = None

        if status == "aprovado":

            token = str(uuid.uuid4())

            PICKING_EMERGENCIAL_ANALISES[token] = {
                "registros": registros,
                "arquivo": arquivo.filename,
                "tipo_atualizacao": tipo_atualizacao,
                "criado_em": time.time()
            }

        # --------------------------------------------------
        # RESPOSTA
        # --------------------------------------------------

        total_registros = len(quantidades_por_pn)

        return {

            "status": status,

            "token": token,

            "arquivo": arquivo.filename,

            "planilha": nome_planilha,

            "tipo_atualizacao": tipo_atualizacao,

            "campo_atualizacao": CAMPOS_ATUALIZACAO[tipo_atualizacao],

            "resumo": {

                "total_registros": total_registros,

                "total_pns": len(pns),

                "total_erros": len(erros),

                "registros_validos": len(registros),

                "pns_nao_encontrados": pns_nao_encontrados,

                "pns_multiplas_posicoes": pns_multiplas_posicoes

            },

            "registros": (
                registros
                if status == "aprovado"
                else []
            ),

            "erros": erros,

            "avisos": [
                erro
                for erro in erros
                if erro["erro"] == "PN não encontrado no inventário."
            ],

            "erros_bloqueantes": erros_bloqueantes

        }

    except HTTPException:

        raise

    except Exception:

        logging.exception(
            "[ATUALIZAÇÃO INVENTÁRIO] Erro na análise"
        )

        raise HTTPException(
            status_code=500,
            detail="Erro ao analisar a planilha."
        )

    finally:

        if workbook is not None:
            workbook.close()


# ==========================================================
# EXECUTAR ATUALIZAÇÃO
# ==========================================================

@inventario_rp.post("/executar-atualizacao")
def executar_atualizacao(
    payload: dict,
    db: Session = Depends(get_db)
):

    try:

        # --------------------------------------------------
        # VALIDAR CONFIRMAÇÃO
        # --------------------------------------------------

        if not payload.get("confirmar"):

            raise HTTPException(
                status_code=400,
                detail="Atualização não confirmada."
            )

        token = payload.get("token")

        if not token:

            raise HTTPException(
                status_code=400,
                detail="Token de confirmação não informado."
            )

        # --------------------------------------------------
        # RECUPERAR ANÁLISE
        # --------------------------------------------------

        analise = PICKING_EMERGENCIAL_ANALISES.get(token)

        if not analise:

            raise HTTPException(
                status_code=400,
                detail="Análise não encontrada ou expirada."
            )

        tipo_atualizacao = analise.get("tipo_atualizacao")

        if tipo_atualizacao not in CAMPOS_ATUALIZACAO:

            raise HTTPException(
                status_code=400,
                detail="Tipo de atualização inválido."
            )

        campo_atualizacao = CAMPOS_ATUALIZACAO[tipo_atualizacao]

        registros = analise.get("registros", [])

        # --------------------------------------------------
        # CONTADORES
        # --------------------------------------------------

        total_processados = 0
        total_atualizados = 0
        total_ignorados = 0

        pns_ignorados = []

        # --------------------------------------------------
        # PROCESSAR REGISTROS
        # --------------------------------------------------

        for registro in registros:

            pn = str(registro.get("pn", "")).strip()

            quantidade = Decimal(
                str(registro.get("quantidade", 0))
            )

            if not pn:
                total_ignorados += 1
                continue

            total_processados += 1

            # ----------------------------------------------
            # CONFERIR SE O PN AINDA EXISTE
            # ----------------------------------------------

            consulta = db.execute(
                text("""
                    SELECT COUNT(*) AS ocorrencias
                    FROM inventario
                    WHERE pn = :pn
                """),
                {"pn": pn}
            ).scalar()

            ocorrencias = int(consulta or 0)

            # ----------------------------------------------
            # PN NÃO ENCONTRADO: IGNORAR E CONTINUAR
            # ----------------------------------------------

            if ocorrencias == 0:

                total_ignorados += 1
                pns_ignorados.append(pn)

                continue

            # ----------------------------------------------
            # PROTEÇÃO CONTRA MÚLTIPLAS POSIÇÕES
            # ----------------------------------------------

            if ocorrencias > 1:

                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"O PN {pn} passou a possuir "
                        f"{ocorrencias} posições no inventário. "
                        "Faça uma nova análise antes de atualizar."
                    )
                )

            # ----------------------------------------------
            # ATUALIZAR PN
            # ----------------------------------------------

            # O nome da coluna vem exclusivamente
            # do dicionário CAMPOS_ATUALIZACAO.

            sql = text(f"""
                UPDATE inventario
                SET {campo_atualizacao} = :quantidade
                WHERE pn = :pn
            """)

            resultado = db.execute(
                sql,
                {
                    "pn": pn,
                    "quantidade": quantidade
                }
            )

            total_atualizados += resultado.rowcount or 0

        # --------------------------------------------------
        # CONFIRMAR TRANSAÇÃO
        # --------------------------------------------------

        db.commit()

        # --------------------------------------------------
        # INVALIDAR TOKEN
        # --------------------------------------------------

        PICKING_EMERGENCIAL_ANALISES.pop(token, None)

        # --------------------------------------------------
        # MENSAGEM FINAL
        # --------------------------------------------------

        if total_atualizados == 0:

            mensagem = (
                "Processamento concluído. "
                "Nenhum registro foi atualizado, pois "
                "nenhum PN válido foi encontrado no inventário."
            )

        elif total_ignorados > 0:

            mensagem = (
                "Atualização concluída com sucesso. "
                f"{total_atualizados} registro(s) atualizado(s) "
                f"e {total_ignorados} registro(s) ignorado(s)."
            )

        else:

            mensagem = (
                "Atualização concluída com sucesso. "
                f"{total_atualizados} registro(s) atualizado(s)."
            )

        return {
            "status": "sucesso",
            "mensagem": mensagem,
            "tipo_atualizacao": tipo_atualizacao,
            "campo_atualizacao": campo_atualizacao,
            "total_processados": total_processados,
            "total_atualizados": total_atualizados,
            "total_ignorados": total_ignorados,
            "pns_ignorados": pns_ignorados
        }

    except HTTPException:
        db.rollback()
        raise

    except Exception as exc:

        db.rollback()

        logging.exception(
            "[ATUALIZAÇÃO INVENTÁRIO] Erro na execução"
        )

        raise HTTPException(
            status_code=500,
            detail="Erro ao executar atualização do inventário."
        )