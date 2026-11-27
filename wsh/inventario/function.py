import unicodedata
import re
import time
from pathlib import Path
from datetime import datetime, date, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from fastapi import HTTPException
from openpyxl import load_workbook
import os
import traceback


TEMPO_EXPIRACAO_ANALISE = 3600

CAMPOS_DECIMAIS_OPCIONAIS = {
    "just_fiscal_sem_grn1",
    "just_emergencial",
    "delta_2",
    "divergencia_valor_unitario"
}


def converter_valor(valor, config, number_format=None):

    campo = config["campo"]
    tipo = config["tipo"]

    nullable = config["nullable"]

    # ------------------------------------------
    # CAMPOS DECIMAIS OPCIONAIS
    # ------------------------------------------

    if tipo == "DECIMAL" and campo in CAMPOS_DECIMAIS_OPCIONAIS:

        if valor_vazio(valor):
            valor = None

        elif isinstance(valor, str) and valor.strip().upper() in (
            "#N/A",
            "#N/D",
            "N/A",
            "NA"
        ):
            valor = None

        if valor is None:
            nullable = True

    # ------------------------------------------
    # TRATAMENTO ESPECIAL DO PN
    # ------------------------------------------

    if campo == "pn":

        if valor is None:
            return validar_valor_mysql(
                valor,
                tipo,
                config["nullable"],
                config.get("tamanho")
            )

        if isinstance(valor, (int, float)) and not isinstance(valor, bool):

            if isinstance(valor, float) and not valor.is_integer():
                raise ValueError("PN não pode possuir casas decimais.")

            texto = str(int(valor))

            if number_format and re.fullmatch(r"0+", number_format):
                texto = texto.zfill(len(number_format))

            valor = texto

    # ------------------------------------------
    # VALIDAÇÃO FINAL
    # ------------------------------------------

    return validar_valor_mysql(
        valor=valor,
        tipo=tipo,
        nullable=nullable,
        tamanho=config.get("tamanho"),
        precisao=config.get("precisao"),
        escala=config.get("escala")
    )

def valor_vazio(valor):
    if valor is None:
        return True

    if isinstance(valor, str) and not valor.strip():
        return True

    return False

def identificar_tipo_excel(valor):

    if valor is None:
        return "VAZIO"

    if isinstance(valor, bool):
        return "BOOLEAN"

    if isinstance(valor, datetime):
        return "DATETIME"

    if isinstance(valor, date):
        return "DATE"

    if isinstance(valor, int):
        return "INTEGER"

    if isinstance(valor, float):
        return "DECIMAL"

    if isinstance(valor, str):
        return "VARCHAR"

    return type(valor).__name__.upper()


def converter_decimal(valor):

    if isinstance(valor, bool):
        raise ValueError("Valor booleano não é permitido.")

    try:
        return Decimal(str(valor).strip())

    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Valor não é numérico.")


def validar_decimal(valor, precisao, escala):

    numero = converter_decimal(valor)

    if not numero.is_finite():
        raise ValueError("Valor decimal inválido.")

    # Arredonda para a escala permitida pelo MySQL
    casas_decimais = Decimal("1").scaleb(-escala)

    numero = numero.quantize(
        casas_decimais,
        rounding=ROUND_HALF_UP
    )

    # Verifica quantidade de dígitos inteiros
    digitos_inteiros = max(
        numero.copy_abs().adjusted() + 1,
        0
    ) if numero != 0 else 0

    if digitos_inteiros > precisao - escala:
        raise ValueError(
            f"Valor excede a precisão DECIMAL({precisao},{escala})."
        )

    return numero


def validar_boolean(valor):

    if isinstance(valor, bool):
        return valor

    if isinstance(valor, int) and valor in (0, 1):
        return bool(valor)

    if isinstance(valor, str):

        texto = valor.strip().lower()

        if texto in ("1", "true", "sim", "s"):
            return True

        if texto in ("0", "false", "nao", "não", "n"):
            return False

    raise ValueError("Valor incompatível com BOOLEAN.")


def validar_valor_mysql(valor, tipo, nullable, tamanho=None,
                        precisao=None, escala=None):

    if valor is None or (
        isinstance(valor, str) and not valor.strip()
    ):

        if nullable:
            return None

        raise ValueError("Campo obrigatório não informado.")

    if tipo == "VARCHAR":

        if not isinstance(valor, str):
            raise ValueError("Esperado texto.")

        texto = valor.strip()

        if tamanho and len(texto) > tamanho:
            raise ValueError(
                f"Texto excede o limite de {tamanho} caracteres."
            )

        return texto

    if tipo == "DECIMAL":

        return validar_decimal(
            valor,
            precisao,
            escala
        )

    if tipo == "BOOLEAN":

        return validar_boolean(valor)

    raise ValueError(f"Tipo não implementado: {tipo}")


def normalizar_cabecalho(valor):
    texto = str(valor or "").strip().lower()

    texto = unicodedata.normalize("NFKD", texto)
    texto = "".join(
        c for c in texto
        if not unicodedata.combining(c)
    )

    return re.sub(r"[^a-z0-9]", "", texto)

def gerar_previa_registros(registros, limite=20):

    previa = []

    for registro in registros[:limite]:

        previa.append({
            "pn": str(registro.get("pn", "")),
            "position": str(registro.get("position", "")),
            "description": str(registro.get("description", "")),
            "valor_unitario": str(registro.get("valor_unitario", ""))
        })

    return previa

ESTRUTURA_INVENTARIO = {
    "pn": {
        "campo": "pn",
        "tipo": "VARCHAR",
        "nullable": False,
        "tamanho": 15
    },
    "position": {
        "campo": "position",
        "tipo": "VARCHAR",
        "nullable": False,
        "tamanho": 6
    },
    "positionaux": {
        "campo": "position_aux",
        "tipo": "VARCHAR",
        "nullable": True,
        "tamanho": 50
    },
    "description": {
        "campo": "description",
        "tipo": "VARCHAR",
        "nullable": False,
        "tamanho": 100
    },
    "valorunitario": {
        "campo": "valor_unitario",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "valortotalantesinventario": {
        "campo": "valor_total_antes_inventario",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "saldoanterior": {
        "campo": "saldo_anterior",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "frozen": {
        "campo": "frozen",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "contagem1": {
        "campo": "contagem_1",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "delta1": {
        "campo": "delta_1",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "justfiscalsemgrn1": {
        "campo": "just_fiscal_sem_grn1",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "justretira": {
        "campo": "just_retira",
        "tipo": "DECIMAL",
        "nullable": True,
        "precisao": 15,
        "escala": 6
    },
    "justemergencial": {
        "campo": "just_emergencial",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "sobrantereclamacaocliente": {
        "campo": "sobrante_reclamacao_cliente",
        "tipo": "DECIMAL",
        "nullable": True,
        "precisao": 15,
        "escala": 6
    },
    "delta2": {
        "campo": "delta_2",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "divergenciavalorunitario": {
        "campo": "divergencia_valor_unitario",
        "tipo": "DECIMAL",
        "nullable": True,
        "precisao": 15,
        "escala": 6
    },
    "contagem2": {
        "campo": "contagem_2",
        "tipo": "DECIMAL",
        "nullable": True,
        "precisao": 15,
        "escala": 6
    },
    "comparativocontagem1e2": {
        "campo": "comparativo_contagem_1_2",
        "tipo": "BOOLEAN",
        "nullable": False
    },
    "contagem3": {
        "campo": "contagem_3",
        "tipo": "DECIMAL",
        "nullable": True,
        "precisao": 15,
        "escala": 6
    },
    "comparativocontagem12e3": {
        "campo": "comparativo_contagem_1_2_3",
        "tipo": "BOOLEAN",
        "nullable": True
    },
    "deltafinal": {
        "campo": "delta_final",
        "tipo": "DECIMAL",
        "nullable": True,
        "precisao": 15,
        "escala": 6
    },
    "valorajuste": {
        "campo": "valor_ajuste",
        "tipo": "DECIMAL",
        "nullable": False,
        "precisao": 15,
        "escala": 6
    },
    "negocio": {
        "campo": "negocio",
        "tipo": "VARCHAR",
        "nullable": True,
        "tamanho": 50
    }
}

# def analisar_planilha(caminho):
#
#     workbook = None
#
#     try:
#
#         # --------------------------------------------------
#         # ABRE ARQUIVO EXCEL
#         # --------------------------------------------------
#
#         workbook = load_workbook(
#             filename=caminho,
#             read_only=True,
#             data_only=True
#         )
#
#         print("\n========== INFORMAÇÕES DO EXCEL ==========")
#         print("Arquivo analisado:", caminho)
#         print("Abas disponíveis:", workbook.sheetnames)
#
#         # --------------------------------------------------
#         # SELECIONA PLANILHA
#         # --------------------------------------------------
#
#         if "Planilha1" not in workbook.sheetnames:
#
#             raise HTTPException(
#                 status_code=400,
#                 detail="A aba Planilha1 não foi encontrada no arquivo."
#             )
#
#         sheet = workbook["Planilha1"]
#
#         print("Aba selecionada:", sheet.title)
#         print("==========================================\n")
#
#         # --------------------------------------------------
#         # LOCALIZA CABEÇALHO
#         # --------------------------------------------------
#
#         linha_cabecalho = None
#         cabecalhos = None
#
#         for numero_linha, linha in enumerate(
#             sheet.iter_rows(
#                 min_row=1,
#                 max_row=30,
#                 values_only=True
#             ),
#             start=1
#         ):
#
#             normalizados = [
#                 normalizar_cabecalho(valor)
#                 for valor in linha
#             ]
#
#             if "pn" in normalizados and "position" in normalizados:
#
#                 linha_cabecalho = numero_linha
#                 cabecalhos = linha
#
#                 break
#
#         if linha_cabecalho is None:
#
#             raise HTTPException(
#                 status_code=400,
#                 detail="Cabeçalhos PN e Position não encontrados."
#             )
#
#         # --------------------------------------------------
#         # MAPEIA CABEÇALHOS
#         # --------------------------------------------------
#
#         indices = {
#             normalizar_cabecalho(nome): indice
#             for indice, nome in enumerate(cabecalhos)
#             if nome is not None
#         }
#
#         print("\n========== CABEÇALHO IDENTIFICADO ==========")
#         print("Linha do cabeçalho:", linha_cabecalho)
#         print("Índices:", indices)
#         print("============================================\n")
#
#         # --------------------------------------------------
#         # VERIFICA COLUNAS
#         # --------------------------------------------------
#
#         colunas_ausentes = [
#             config["campo"]
#             for chave, config in ESTRUTURA_INVENTARIO.items()
#             if chave not in indices
#         ]
#
#         if colunas_ausentes:
#
#             raise HTTPException(
#                 status_code=400,
#                 detail={
#                     "mensagem": "Colunas esperadas não encontradas.",
#                     "colunas_ausentes": colunas_ausentes
#                 }
#             )
#
#         # --------------------------------------------------
#         # RELATÓRIO POR COLUNA
#         # --------------------------------------------------
#
#         relatorio_colunas = {}
#
#         for config in ESTRUTURA_INVENTARIO.values():
#
#             relatorio_colunas[config["campo"]] = {
#
#                 "tipo_mysql": config["tipo"],
#
#                 "nullable": config["nullable"],
#
#                 "tipo_excel_encontrado": {},
#
#                 "preenchidos": 0,
#
#                 "vazios": 0,
#
#                 "incompativeis": 0,
#
#                 "erros": []
#
#             }
#
#         # --------------------------------------------------
#         # CONTADORES
#         # --------------------------------------------------
#
#         total_registros = 0
#
#         registros_invalidos = 0
#
#         total_erros = 0
#
#         duplicados = 0
#
#         identificadores = {}
#
#         erros = []
#
#         duplicados_detalhes = []
#
#         registros_validos = []
#
#         amostra_registros = []
#
#         # --------------------------------------------------
#         # PERCORRE PLANILHA
#         # --------------------------------------------------
#
#         for numero_linha, linha in enumerate(
#             sheet.iter_rows(
#                 min_row=linha_cabecalho + 1
#             ),
#             start=linha_cabecalho + 1
#         ):
#
#             # ----------------------------------------------
#             # IGNORA LINHAS COMPLETAMENTE VAZIAS
#             # ----------------------------------------------
#
#             if not any(
#                 cell.value is not None
#                 for cell in linha
#             ):
#                 continue
#
#             total_registros += 1
#
#             erros_linha = []
#
#             registro = {}
#
#             valores_originais = {}
#
#             # ----------------------------------------------
#             # VALIDA CAMPOS
#             # ----------------------------------------------
#
#             for chave, config in ESTRUTURA_INVENTARIO.items():
#
#                 indice = indices[chave]
#
#                 cell = (
#                     linha[indice]
#                     if indice < len(linha)
#                     else None
#                 )
#
#                 valor = cell.value if cell else None
#
#                 campo = config["campo"]
#
#                 valores_originais[campo] = valor
#
#                 relatorio = relatorio_colunas[campo]
#
#                 # ------------------------------------------
#                 # IDENTIFICA TIPO DO EXCEL
#                 # ------------------------------------------
#
#                 tipo_encontrado = identificar_tipo_excel(valor)
#
#                 tipos = relatorio["tipo_excel_encontrado"]
#
#                 tipos[tipo_encontrado] = (
#                     tipos.get(tipo_encontrado, 0) + 1
#                 )
#
#                 # ------------------------------------------
#                 # CONTABILIZA PREENCHIDOS E VAZIOS
#                 # ------------------------------------------
#
#                 vazio = valor_vazio(valor)
#
#                 if vazio:
#
#                     relatorio["vazios"] += 1
#
#                 else:
#
#                     relatorio["preenchidos"] += 1
#
#                 # ------------------------------------------
#                 # CAMPO VAZIO
#                 # ------------------------------------------
#
#                 if vazio:
#
#                     # Campo opcional:
#                     # aceita NULL no MySQL.
#
#                     if config["nullable"]:
#
#                         registro[campo] = None
#
#                         continue
#
#                     # Campo obrigatório:
#                     # não gera erro genérico de vazio.
#                     # Apenas impede que o registro seja
#                     # importado com dados obrigatórios ausentes.
#
#                     detalhe = {
#
#                         "linha": numero_linha,
#
#                         "campo": campo,
#
#                         "valor": "",
#
#                         "erro": "Campo obrigatório não preenchido."
#
#                     }
#
#                     relatorio["incompativeis"] += 1
#
#                     relatorio["erros"].append(detalhe)
#
#                     erros_linha.append(detalhe)
#
#                     registro[campo] = None
#
#                     continue
#
#                 # ------------------------------------------
#                 # CONVERSÃO DO VALOR
#                 # ------------------------------------------
#
#                 try:
#
#                     valor_convertido = converter_valor(
#                         valor,
#                         config,
#                         cell.number_format if cell else None
#                     )
#
#                     registro[campo] = valor_convertido
#
#                 except ValueError as erro:
#
#                     relatorio["incompativeis"] += 1
#
#                     detalhe = {
#
#                         "linha": numero_linha,
#
#                         "campo": campo,
#
#                         "valor": str(valor),
#
#                         "erro": str(erro)
#
#                     }
#
#                     relatorio["erros"].append(detalhe)
#
#                     erros_linha.append(detalhe)
#
#             # ----------------------------------------------
#             # IDENTIFICA PN E POSITION
#             # ----------------------------------------------
#
#             pn = registro.get("pn")
#
#             position = registro.get("position")
#
#             # ----------------------------------------------
#             # DUPLICIDADE PN + POSITION
#             # ----------------------------------------------
#
#             if pn and position:
#
#                 identificador = (pn, position)
#
#                 if identificador in identificadores:
#
#                     duplicados += 1
#
#                     primeira_ocorrencia = identificadores[identificador]
#
#                     primeira_linha = primeira_ocorrencia["linha"]
#
#                     detalhe_duplicado = {
#
#                         "linha": numero_linha,
#
#                         "pn": pn,
#
#                         "position": position,
#
#                         "primeira_ocorrencia": primeira_linha,
#
#                         "segunda_ocorrencia": numero_linha,
#
#                         "erro": "PN + Position repetidos. Importação permitida."
#
#                     }
#
#                     duplicados_detalhes.append(detalhe_duplicado)
#
#                     print(
#                         f"[INVENTARIO] Duplicidade informativa: "
#                         f"PN={pn}, Position={position}, "
#                         f"linhas={primeira_linha} e {numero_linha}"
#                     )
#
#                 else:
#
#                     identificadores[identificador] = {
#
#                         "linha": numero_linha,
#
#                         "valores": valores_originais.copy()
#
#                     }
#
#             # ----------------------------------------------
#             # COMPLEMENTA ERROS COM PN E POSITION
#             # ----------------------------------------------
#
#             for detalhe in erros_linha:
#
#                 detalhe["pn"] = (
#                     str(pn)
#                     if pn is not None
#                     else str(valores_originais.get("pn") or "")
#                 )
#
#                 detalhe["position"] = (
#                     str(position)
#                     if position is not None
#                     else str(valores_originais.get("position") or "")
#                 )
#
#                 total_erros += 1
#
#             # ----------------------------------------------
#             # RESULTADO DA LINHA
#             # ----------------------------------------------
#
#             if erros_linha:
#
#                 registros_invalidos += 1
#
#                 erros.append({
#
#                     "linha": numero_linha,
#
#                     "pn": (
#                         str(pn)
#                         if pn is not None
#                         else str(valores_originais.get("pn") or "")
#                     ),
#
#                     "position": (
#                         str(position)
#                         if position is not None
#                         else str(valores_originais.get("position") or "")
#                     ),
#
#                     "erros": erros_linha
#
#                 })
#
#             else:
#
#                 registros_validos.append(registro)
#
#             # ----------------------------------------------
#             # NÃO GERA PRÉVIA DOS REGISTROS
#             # ----------------------------------------------
#             # Os dados serão importados.
#             # Não precisamos exibir registros individuais
#             # na tela.
#             #
#             # A lista amostra_registros permanece vazia.
#
#         # --------------------------------------------------
#         # RESUMO
#         # --------------------------------------------------
#
#         registros_importaveis = (
#             total_registros - registros_invalidos
#         )
#
#         status = (
#             "aprovado"
#             if registros_invalidos == 0 and total_registros > 0
#             else "com_inconsistencias"
#         )
#
#         # --------------------------------------------------
#         # RESULTADO FINAL
#         # --------------------------------------------------
#
#         print("\n========== RESULTADO DA ANÁLISE ==========")
#
#         print("Arquivo:", Path(caminho).name)
#
#         print("Total de registros:", total_registros)
#
#         print("Registros válidos:", len(registros_validos))
#
#         print("Registros inválidos:", registros_invalidos)
#
#         print("Total de erros:", total_erros)
#
#         print("Duplicidades:", duplicados)
#
#         print("Registros importáveis:", registros_importaveis)
#
#         print("Status:", status)
#
#         print("==========================================\n")
#
#         # --------------------------------------------------
#         # RETORNO
#         # --------------------------------------------------
#
#         return {
#
#             "arquivo": Path(caminho).name,
#
#             "planilha": sheet.title,
#
#             "linha_cabecalho": linha_cabecalho,
#
#             "resumo": {
#
#                 "total_registros": total_registros,
#
#                 "registros_invalidos": registros_invalidos,
#
#                 "registros_validos": len(registros_validos),
#
#                 "total_erros": total_erros,
#
#                 "duplicados": duplicados,
#
#                 "registros_importaveis": registros_importaveis
#
#             },
#
#             "compatibilidade": relatorio_colunas,
#
#             "duplicados_detalhes": [],
#
#             "erros": erros,
#
#             "amostra_registros": [],
#
#             "total_amostra": 0,
#
#             "campos_mysql_sem_excel": [
#
#                 {
#                     "campo": "id",
#                     "motivo": "Gerado automaticamente pelo MySQL."
#                 },
#
#                 {
#                     "campo": "item_group",
#                     "motivo": "Não existe na planilha; aceita NULL."
#                 },
#
#                 {
#                     "campo": "criado_em",
#                     "motivo": "Gerado automaticamente pelo MySQL."
#                 }
#
#             ],
#
#             "status": status,
#
#             "_registros": registros_validos
#
#         }
#
#     except HTTPException:
#
#         raise
#
#     except Exception as erro:
#
#         raise HTTPException(
#             status_code=500,
#             detail=f"Erro ao analisar Excel: {str(erro)}"
#         )
#
#     finally:
#
#         if workbook:
#
#             workbook.close()



def verificar_valores_armazenados(caminho):

    wb = None

    try:

        wb = load_workbook(
            caminho,
            data_only=True,
            read_only=True
        )

        ws = wb["Planilha1"]

        print("\n========== VALORES ARMAZENADOS ==========")

        for referencia in ["E42374", "F42374", "G42374"]:

            valor = ws[referencia].value

            print(
                f"{referencia}: "
                f"valor={repr(valor)} | "
                f"tipo={type(valor).__name__}"
            )

        print("=========================================")

    except Exception as erro:

        print(
            f"[ERRO] {type(erro).__name__}: {erro}"
        )

    finally:

        if wb is not None:
            wb.close()

            print("[INFO] Workbook fechado.")


def analisar_planilha(caminho):

    from pathlib import Path

    print("\n" + "=" * 80)
    print("[INVENTARIO] INICIANDO ANALISE DA PLANILHA")
    print("=" * 80)

    workbook = None

    try:

        # ==================================================
        # 1. VALIDAÇÃO INICIAL
        # ==================================================

        print("[INVENTARIO] Etapa 1 - Validando arquivo...")

        if not caminho:
            raise ValueError("Caminho do arquivo não informado.")

        caminho = Path(caminho)

        if not caminho.exists():
            raise FileNotFoundError(
                f"Arquivo não encontrado: {caminho}"
            )

        if caminho.suffix.lower() != ".xlsx":
            raise ValueError(
                "O arquivo precisa estar no formato .xlsx"
            )

        if not isinstance(ESTRUTURA_INVENTARIO, dict):
            raise TypeError(
                "ESTRUTURA_INVENTARIO precisa ser um dicionário."
            )

        print(f"[INVENTARIO] Arquivo: {caminho}")
        print(f"[INVENTARIO] Tamanho: {caminho.stat().st_size} bytes")

        # ==================================================
        # 2. CONFIGURAÇÃO DOS CAMPOS
        # ==================================================

        print("[INVENTARIO] Etapa 2 - Configurando campos...")

        CAMPOS_IMPORTACAO = {
            "pn",
            "position",
            "position_aux",
            "description",
            "valor_unitario",
            "valor_total_antes_inventario",
            "saldo_anterior",
            "frozen"
        }

        CAMPOS_OBRIGATORIOS = {
            "pn",
            "valor_unitario"
        }

        MAPEAMENTO_CABECALHOS = {
            "pn": "pn",
            "position": "position",
            "positionaux": "position_aux",
            "description": "description",
            "valorunitario": "valor_unitario",
            "valortotalantesinventario": "valor_total_antes_inventario",
            "saldoanterior": "saldo_anterior",
            "frozen": "frozen"
        }

        MAPEAMENTO_ESTRUTURA = {
            "pn": "pn",
            "position": "position",
            "position_aux": "positionaux",
            "description": "description",
            "valor_unitario": "valorunitario",
            "valor_total_antes_inventario": "valortotalantesinventario",
            "saldo_anterior": "saldoanterior",
            "frozen": "frozen"
        }

        print(
            f"[INVENTARIO] Campos de importação: "
            f"{len(CAMPOS_IMPORTACAO)}"
        )

        print(
            f"[INVENTARIO] Campos obrigatórios: "
            f"{CAMPOS_OBRIGATORIOS}"
        )

        # ==================================================
        # 3. FUNÇÕES AUXILIARES
        # ==================================================

        def normalizar_cabecalho_local(valor):

            if valor is None:
                return ""

            texto = str(valor).strip().lower()

            texto = unicodedata.normalize("NFKD", texto)

            texto = "".join(
                caractere
                for caractere in texto
                if not unicodedata.combining(caractere)
            )

            texto = re.sub(r"[^a-z0-9]", "", texto)

            return texto

        def valor_vazio_local(valor):

            if valor is None:
                return True

            if isinstance(valor, str):
                return valor.strip() == ""

            return False

        def identificar_tipo_local(valor):

            if valor is None:
                return "VAZIO"

            if isinstance(valor, bool):
                return "BOOLEAN"

            if isinstance(valor, (int, float, Decimal)):
                return "NUMERICO"

            if isinstance(valor, str):
                return "TEXTO"

            return type(valor).__name__.upper()

        # ==================================================
        # 4. ABERTURA DO EXCEL
        # ==================================================

        print("[INVENTARIO] Etapa 3 - Abrindo arquivo Excel...")

        workbook = load_workbook(
            filename=str(caminho),
            read_only=True,
            data_only=True
        )

        print("[INVENTARIO] Excel aberto com sucesso.")

        print(
            "[INVENTARIO] Modo de leitura: data_only=True"
        )

        print(
            "[INVENTARIO] Serão utilizados exclusivamente "
            "os valores salvos pelo Excel."
        )

        # ==================================================
        # 5. IDENTIFICAÇÃO DA PLANILHA
        # ==================================================

        print("[INVENTARIO] Etapa 4 - Localizando Planilha1...")

        if "Planilha1" not in workbook.sheetnames:

            raise ValueError(
                f"A aba 'Planilha1' não foi encontrada. "
                f"Abas disponíveis: {workbook.sheetnames}"
            )

        # IMPORTANTE:
        # Nenhuma outra aba será acessada.

        sheet = workbook["Planilha1"]

        print(
            f"[INVENTARIO] Planilha selecionada: "
            f"{sheet.title}"
        )

        print(
            f"[INVENTARIO] Dimensão informada: "
            f"{sheet.max_row} linhas x "
            f"{sheet.max_column} colunas"
        )

        # ==================================================
        # 6. LOCALIZAR CABEÇALHO
        # ==================================================

        print("[INVENTARIO] Etapa 5 - Localizando cabeçalho...")

        linha_cabecalho = None

        for numero_linha, row in enumerate(
            sheet.iter_rows(min_row=1, max_row=30),
            start=1
        ):

            for numero_coluna, cell in enumerate(row):

                nome_normalizado = normalizar_cabecalho_local(
                    cell.value
                )

                if nome_normalizado == "pn":

                    linha_cabecalho = numero_linha

                    print(
                        f"[INVENTARIO] Cabeçalho PN encontrado "
                        f"na linha {linha_cabecalho}, "
                        f"coluna {numero_coluna + 1}"
                    )

                    break

            if linha_cabecalho is not None:
                break

        if linha_cabecalho is None:

            raise ValueError(
                "Não foi possível localizar o cabeçalho PN "
                "nas primeiras 30 linhas."
            )

        # ==================================================
        # 7. MAPEAR COLUNAS DO EXCEL
        # ==================================================

        print("[INVENTARIO] Etapa 6 - Mapeando colunas...")

        indices = {}

        linha_cabecalho_excel = next(
            sheet.iter_rows(
                min_row=linha_cabecalho,
                max_row=linha_cabecalho
            )
        )

        for numero_coluna, cell in enumerate(
            linha_cabecalho_excel
        ):

            nome_original = cell.value

            nome_normalizado = normalizar_cabecalho_local(
                nome_original
            )

            campo = MAPEAMENTO_CABECALHOS.get(
                nome_normalizado
            )

            if campo:

                if campo in indices:

                    raise ValueError(
                        f"Coluna duplicada no Excel para o campo "
                        f"'{campo}'."
                    )

                indices[campo] = numero_coluna

                print(
                    f"[INVENTARIO] Coluna identificada: "
                    f"{nome_original} -> {campo} "
                    f"(coluna {numero_coluna + 1})"
                )

        print(
            f"[INVENTARIO] Total de colunas identificadas: "
            f"{len(indices)}"
        )

        # ==================================================
        # 8. VALIDAR CAMPOS OBRIGATÓRIOS
        # ==================================================

        print(
            "[INVENTARIO] Etapa 7 - "
            "Validando cabeçalhos obrigatórios..."
        )

        campos_obrigatorios_ausentes = (
            CAMPOS_OBRIGATORIOS - set(indices.keys())
        )

        if campos_obrigatorios_ausentes:

            raise ValueError(
                "Campos obrigatórios não encontrados no Excel: "
                f"{sorted(campos_obrigatorios_ausentes)}"
            )

        print(
            "[INVENTARIO] Cabeçalhos obrigatórios encontrados."
        )

        # ==================================================
        # 9. MONTAR ESTRUTURA DE IMPORTAÇÃO
        # ==================================================

        print(
            "[INVENTARIO] Etapa 8 - "
            "Montando estrutura MySQL..."
        )

        estrutura_importacao = {}

        for campo_importacao, chave_estrutura in (
            MAPEAMENTO_ESTRUTURA.items()
        ):

            config = ESTRUTURA_INVENTARIO.get(
                chave_estrutura
            )

            if config is None:

                print(
                    f"[INVENTARIO][AVISO] "
                    f"Configuração não encontrada: "
                    f"{chave_estrutura}"
                )

                continue

            if not isinstance(config, dict):

                raise TypeError(
                    f"A configuração de '{chave_estrutura}' "
                    f"não é um dicionário."
                )

            estrutura_importacao[campo_importacao] = config

        campos_sem_estrutura = (
            CAMPOS_IMPORTACAO - set(estrutura_importacao.keys())
        )

        if campos_sem_estrutura:

            raise ValueError(
                "Campos sem configuração na estrutura MySQL: "
                f"{sorted(campos_sem_estrutura)}"
            )

        print(
            f"[INVENTARIO] Estrutura montada: "
            f"{len(estrutura_importacao)} campos."
        )

        # ==================================================
        # 10. RELATÓRIO DE COMPATIBILIDADE
        # ==================================================

        print(
            "[INVENTARIO] Etapa 9 - "
            "Preparando compatibilidade..."
        )

        compatibilidade = {}

        for campo, config in estrutura_importacao.items():

            compatibilidade[campo] = {
                "tipo_mysql": config.get("tipo"),

                "nullable": campo not in CAMPOS_OBRIGATORIOS,

                "tipo_excel_encontrado": None,

                "preenchidos": 0,

                "vazios": 0,

                "incompativeis": 0,

                "erros": []
            }

        campos_mysql_sem_excel = sorted(
            CAMPOS_IMPORTACAO - set(indices.keys())
        )

        print(
            f"[INVENTARIO] Campos MySQL sem coluna Excel: "
            f"{campos_mysql_sem_excel}"
        )

        # ==================================================
        # 11. VARIÁVEIS DE CONTROLE
        # ==================================================

        registros = []

        erros = []

        duplicados_detalhes = []

        ocorrencias_pn_position = {}

        total_registros = 0

        registros_invalidos = 0

        registros_validos = 0

        # ==================================================
        # 12. PROCESSAR REGISTROS
        # ==================================================

        print(
            "[INVENTARIO] Etapa 10 - "
            "Iniciando leitura dos registros..."
        )

        for numero_linha, row in enumerate(
            sheet.iter_rows(
                min_row=linha_cabecalho + 1
            ),
            start=linha_cabecalho + 1
        ):

            try:

                # ------------------------------------------
                # IGNORAR LINHAS VAZIAS
                # ------------------------------------------

                if all(
                    valor_vazio_local(cell.value)
                    for cell in row
                ):

                    continue

                total_registros += 1

                registro = {}

                erros_linha = []

                # ------------------------------------------
                # PROCESSAR CADA CAMPO
                # ------------------------------------------

                for campo, config in estrutura_importacao.items():

                    indice = indices.get(campo)

                    if indice is None:

                        valor = None

                        cell = None

                    elif indice >= len(row):

                        valor = None

                        cell = None

                    else:

                        cell = row[indice]

                        valor = cell.value

                    # --------------------------------------
                    # CAMPO VAZIO
                    # --------------------------------------

                    if valor_vazio_local(valor):

                        registro[campo] = None

                        compatibilidade[campo]["vazios"] += 1

                        if campo in CAMPOS_OBRIGATORIOS:

                            erros_linha.append(
                                f"Campo obrigatório '{campo}' vazio."
                            )

                        continue

                    # --------------------------------------
                    # IDENTIFICAR TIPO EXCEL
                    # --------------------------------------

                    tipo_excel = identificar_tipo_local(valor)

                    tipos_anteriores = (
                        compatibilidade[campo][
                            "tipo_excel_encontrado"
                        ]
                    )

                    if tipos_anteriores is None:

                        compatibilidade[campo][
                            "tipo_excel_encontrado"
                        ] = tipo_excel

                    elif tipo_excel not in str(
                        tipos_anteriores
                    ).split(","):

                        compatibilidade[campo][
                            "tipo_excel_encontrado"
                        ] = (
                            f"{tipos_anteriores},{tipo_excel}"
                        )

                    # --------------------------------------
                    # CONVERTER VALOR
                    # --------------------------------------

                    try:

                        # Utiliza o valor salvo pelo Excel.
                        # Não recalcula fórmulas.
                        # Não utiliza a formatação visual
                        # para alterar o valor numérico.

                        valor_convertido = converter_valor(
                            valor,
                            config,
                            cell.number_format if cell else None
                        )

                        registro[campo] = valor_convertido

                        compatibilidade[campo][
                            "preenchidos"
                        ] += 1

                    except Exception as erro_conversao:

                        mensagem = (
                            f"Linha {numero_linha}, "
                            f"campo '{campo}': "
                            f"{str(erro_conversao)}"
                        )

                        print("\n" + "!" * 80)

                        print(
                            "[INVENTARIO][VALOR INVALIDO]"
                        )

                        print(
                            f"Linha Excel: {numero_linha}"
                        )

                        print(f"Campo: {campo}")

                        print(
                            f"Célula: "
                            f"{cell.coordinate if cell else 'NÃO LOCALIZADA'}"
                        )

                        print(
                            f"Valor original: {repr(valor)}"
                        )

                        print(
                            f"Tipo Python: {type(valor).__name__}"
                        )

                        print(
                            f"Formato Excel: "
                            f"{cell.number_format if cell else 'N/A'}"
                        )

                        print(
                            f"Erro: {str(erro_conversao)}"
                        )

                        print("!" * 80 + "\n")

                        compatibilidade[campo][
                            "incompativeis"
                        ] += 1

                        compatibilidade[campo][
                            "erros"
                        ].append({

                            "linha": numero_linha,

                            "valor": str(valor),

                            "tipo": type(valor).__name__,

                            "formato_excel": (
                                cell.number_format
                                if cell
                                else None
                            ),

                            "erro": str(erro_conversao)

                        })

                        erros_linha.append(mensagem)

                        registro[campo] = None

                # ------------------------------------------
                # VALIDAR PN E POSITION
                # ------------------------------------------

                pn = registro.get("pn")

                position = registro.get("position")

                # ------------------------------------------
                # VERIFICAR DUPLICIDADE
                # ------------------------------------------

                if pn and position:

                    chave = (
                        str(pn).strip(),
                        str(position).strip()
                    )

                    if chave in ocorrencias_pn_position:

                        primeira_ocorrencia = (
                            ocorrencias_pn_position[chave]
                        )

                        duplicados_detalhes.append({

                            "linha": numero_linha,

                            "pn": str(pn),

                            "position": str(position),

                            "primeira_ocorrencia": (
                                primeira_ocorrencia
                            ),

                            "segunda_ocorrencia": (
                                numero_linha
                            ),

                            "erro": (
                                "PN e Position duplicados "
                                "na planilha."
                            )

                        })

                    else:

                        ocorrencias_pn_position[
                            chave
                        ] = numero_linha

                # ------------------------------------------
                # REGISTRAR ERROS DA LINHA
                # ------------------------------------------

                if erros_linha:

                    registros_invalidos += 1

                    erros.append({

                        "linha": numero_linha,

                        "pn": (
                            str(pn)
                            if pn is not None
                            else None
                        ),

                        "position": (
                            str(position)
                            if position is not None
                            else None
                        ),

                        "erros": erros_linha

                    })

                else:

                    registros_validos += 1

                    registros.append(registro)

                # ------------------------------------------
                # LOG DE PROGRESSO
                # ------------------------------------------

                if total_registros % 5000 == 0:

                    print(
                        f"[INVENTARIO] Processados: "
                        f"{total_registros} registros..."
                    )

            except Exception as erro_linha:

                print(
                    f"[INVENTARIO][ERRO LINHA {numero_linha}] "
                    f"{str(erro_linha)}"
                )

                traceback.print_exc()

                registros_invalidos += 1

                erros.append({

                    "linha": numero_linha,

                    "pn": None,

                    "position": None,

                    "erros": [
                        f"Erro inesperado ao processar linha: "
                        f"{str(erro_linha)}"
                    ]

                })

        # ==================================================
        # 13. RESUMO
        # ==================================================

        print(
            "[INVENTARIO] Etapa 11 - Gerando resumo..."
        )

        resumo = {

            "total_registros": total_registros,

            "registros_invalidos": registros_invalidos,

            "registros_validos": registros_validos,

            "total_erros": len(erros),

            "duplicados": len(duplicados_detalhes),

            "registros_importaveis": len(registros)

        }

        print("[INVENTARIO] RESUMO:")

        print(f"  Total: {total_registros}")

        print(f"  Válidos: {registros_validos}")

        print(f"  Inválidos: {registros_invalidos}")

        print(f"  Erros: {len(erros)}")

        print(f"  Duplicados: {len(duplicados_detalhes)}")

        # ==================================================
        # 14. AMOSTRA DE REGISTROS
        # ==================================================

        print(
            "[INVENTARIO] Etapa 12 - Gerando amostra..."
        )

        amostra_registros = []

        for registro in registros[:20]:

            amostra_registros.append({

                "pn": str(
                    registro.get("pn", "") or ""
                ),

                "position": str(
                    registro.get("position", "") or ""
                ),

                "description": str(
                    registro.get("description", "") or ""
                ),

                "valor_unitario": str(
                    registro.get("valor_unitario", "") or ""
                )

            })

        # ==================================================
        # 15. RETORNO
        # ==================================================

        resultado = {

            "arquivo": caminho.name,

            "planilha": sheet.title,

            "linha_cabecalho": linha_cabecalho,

            "resumo": resumo,

            "compatibilidade": compatibilidade,

            "duplicados_detalhes": duplicados_detalhes,

            "erros": erros,

            "amostra_registros": amostra_registros,

            "total_amostra": len(amostra_registros),

            "campos_mysql_sem_excel": campos_mysql_sem_excel,

            "status": (
                "aprovado"
                if registros_validos > 0
                else "ERRO"
            ),

            "_registros": registros

        }

        print(
            "[INVENTARIO] Análise concluída com sucesso."
        )

        print("=" * 80 + "\n")

        return resultado

    # ======================================================
    # TRATAMENTO DE ERROS HTTP
    # ======================================================

    except HTTPException:

        print("[INVENTARIO][HTTP EXCEPTION]")

        traceback.print_exc()

        raise

    # ======================================================
    # TRATAMENTO DE ERROS GERAIS
    # ======================================================

    except Exception as erro:

        print("\n" + "!" * 80)

        print("[INVENTARIO][ERRO FATAL]")

        print(
            f"[INVENTARIO] Tipo: "
            f"{type(erro).__name__}"
        )

        print(
            f"[INVENTARIO] Mensagem: "
            f"{str(erro)}"
        )

        print(
            "[INVENTARIO] TRACEBACK COMPLETO:"
        )

        traceback.print_exc()

        print("!" * 80 + "\n")

        raise HTTPException(
            status_code=500,
            detail=(
                f"Erro ao analisar Excel: "
                f"{type(erro).__name__}: {str(erro)}"
            )
        )

    # ======================================================
    # FECHAMENTO DO WORKBOOK
    # ======================================================

    finally:

        if workbook is not None:

            try:

                workbook.close()

                print(
                    "[INVENTARIO] Workbook fechado corretamente."
                )

            except Exception as erro_fechamento:

                print(
                    "[INVENTARIO][AVISO] "
                    f"Erro ao fechar workbook: "
                    f"{str(erro_fechamento)}"
                )

                traceback.print_exc()

# ==========================================================
# LIMPEZA DE ARQUIVOS TEMPORÁRIOS
# ==========================================================

def limpar_analises_expiradas(arquivos_analisados):

    agora = time.time()

    expirados = []

    for token, dados in list(arquivos_analisados.items()):

        if agora - dados["criado_em"] > TEMPO_EXPIRACAO_ANALISE:

            expirados.append(token)

    for token in expirados:

        dados = arquivos_analisados.pop(token, None)

        if dados:

            caminho = Path(dados["caminho"])

            try:

                caminho.unlink(missing_ok=True)

            except OSError as erro:

                print(
                    f"[INVENTARIO] Erro ao remover arquivo temporário: {erro}"
                )

def normalizar_cabecalho_atualizacao(valor):
    """
    Normaliza cabeçalhos:
    Contagem_1, Contagem 1 e Contagem-1
    serão reconhecidos como contagem1.
    """

    texto = str(valor or "").strip().lower()

    texto = unicodedata.normalize("NFKD", texto)
    texto = "".join(
        caractere
        for caractere in texto
        if not unicodedata.combining(caractere)
    )

    return re.sub(r"[^a-z0-9]", "", texto)


def converter_contagem_atualizacao(valor):
    """
    Converte valores numéricos da planilha para Decimal.

    Células vazias retornam None para preservar
    o valor que já existe no banco.
    """

    if valor is None or str(valor).strip() == "":
        return None

    if isinstance(valor, Decimal):
        return valor

    texto = str(valor).strip()

    # Formato brasileiro: 1.234,56
    if "," in texto:
        texto = texto.replace(".", "").replace(",", ".")

    try:
        return Decimal(texto)

    except InvalidOperation:
        raise ValueError(
            f"Valor de contagem inválido: {valor}"
        )

def analisar_planilha_atualizacao(caminho):

    workbook = load_workbook(
        caminho,
        read_only=True,
        data_only=True
    )

    try:

        # --------------------------------------------------
        # LOCALIZA A ABA E O CABEÇALHO
        # --------------------------------------------------

        mapeamento = None
        linha_cabecalho = None
        nome_planilha = None

        colunas_obrigatorias = {
            "pn": "pn",
            "position": "position",
            "contagem1": "contagem_1",
            "contagem2": "contagem_2",
            "contagem3": "contagem_3"
        }

        for planilha in workbook.worksheets:

            for numero_linha, linha in enumerate(
                planilha.iter_rows(
                    min_row=1,
                    max_row=30,
                    values_only=True
                ),
                start=1
            ):

                cabecalhos = {}

                for indice, valor in enumerate(linha):

                    nome = normalizar_cabecalho_atualizacao(valor)

                    if nome:
                        cabecalhos[nome] = indice

                if all(
                    coluna in cabecalhos
                    for coluna in colunas_obrigatorias
                ):

                    mapeamento = {
                        campo: cabecalhos[cabecalho]
                        for cabecalho, campo
                        in colunas_obrigatorias.items()
                    }

                    linha_cabecalho = numero_linha
                    nome_planilha = planilha.title

                    break

            if mapeamento:
                break

        if not mapeamento:

            raise ValueError(
                "Não foi encontrada uma aba com os cabeçalhos "
                "PN, Position, Contagem_1, Contagem_2 e Contagem_3."
            )

        # --------------------------------------------------
        # PROCESSA OS REGISTROS
        # --------------------------------------------------

        registros = []
        erros = []

        total_registros = 0
        registros_sem_contagem = 0

        planilha = workbook[nome_planilha]

        for numero_linha, linha in enumerate(
            planilha.iter_rows(
                min_row=linha_cabecalho + 1,
                values_only=True
            ),
            start=linha_cabecalho + 1
        ):

            pn = linha[mapeamento["pn"]]
            position = linha[mapeamento["position"]]

            # Ignora linhas completamente vazias
            if pn is None and position is None:
                continue

            total_registros += 1

            try:

                if pn is None or str(pn).strip() == "":
                    raise ValueError("PN não preenchido.")

                if position is None or str(position).strip() == "":
                    raise ValueError("Position não preenchida.")

                registro = {
                    "pn": str(pn).strip(),
                    "position": str(position).strip(),
                    "contagem_1": converter_contagem_atualizacao(
                        linha[mapeamento["contagem_1"]]
                    ),
                    "contagem_2": converter_contagem_atualizacao(
                        linha[mapeamento["contagem_2"]]
                    ),
                    "contagem_3": converter_contagem_atualizacao(
                        linha[mapeamento["contagem_3"]]
                    )
                }

                if all(
                    registro[campo] is None
                    for campo in (
                        "contagem_1",
                        "contagem_2",
                        "contagem_3"
                    )
                ):
                    registros_sem_contagem += 1

                registros.append(registro)

            except Exception as erro:

                erros.append({
                    "linha": numero_linha,
                    "pn": str(pn or ""),
                    "position": str(position or ""),
                    "erro": str(erro)
                })

        # --------------------------------------------------
        # RESULTADO
        # --------------------------------------------------

        registros_validos = len(registros)

        status = (
            "aprovado"
            if registros_validos > 0 and len(erros) == 0
            else "reprovado"
        )

        return {
            "arquivo": caminho.name,
            "planilha": nome_planilha,
            "linha_cabecalho": linha_cabecalho,

            "resumo": {
                "total_registros": total_registros,
                "registros_validos": registros_validos,
                "registros_invalidos": len(erros),
                "total_erros": len(erros),
                "registros_sem_contagem": registros_sem_contagem
            },

            "erros": erros,
            "status": status,

            "_registros": registros
        }

    finally:
        workbook.close()

def formatar_booleano(valor):

    if valor is None:
        return "--"

    return "Sim" if bool(valor) else "Não"





def formatar_valor_br(valor, casas_decimais=6):

    if valor is None or valor == "":
        return "--"

    try:
        numero = Decimal(str(valor))

        if not numero.is_finite():
            return "--"

        fator = Decimal("1").scaleb(-casas_decimais)

        numero = numero.quantize(
            fator,
            rounding=ROUND_HALF_UP
        )

        valor_formatado = f"{numero:,.{casas_decimais}f}"

        return (
            valor_formatado
            .replace(",", "#")
            .replace(".", ",")
            .replace("#", ".")
        )

    except (InvalidOperation, ValueError, TypeError):
        return "--"
    