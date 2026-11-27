from sqlalchemy.orm import Session
from models.impressora.configuracao_impressora import ConfiguracaoImpressora
from fastapi import APIRouter, Depends, HTTPException
from connection.db_connection import SessionLocal
from pydantic import BaseModel
from typing import Optional, Dict, Any

printer_rp = APIRouter(prefix="/impressoras", tags=["Impressoras"])


# ==========================================
# 1. SCHEMAS DE VALIDAÇÃO (PYDANTIC)
# ==========================================
class ConfiguracaoImpressoraCreate(BaseModel):
    nome: str
    descricao: Optional[str] = None
    fabricante: Optional[str] = None
    modelo: Optional[str] = None
    linguagem_impressao: Optional[str] = "ZPL"
    resolucao_dpi: Optional[int] = 203
    modo_midia: Optional[str] = "N"
    largura: Optional[int] = None
    comprimento: Optional[int] = None
    deslocamento_vertical: Optional[int] = 0
    ajuste_parada: Optional[int] = 0
    velocidade: Optional[int] = None
    densidade: Optional[int] = None
    parametros_especificos: Optional[Dict[str, Any]] = None
    padrao: Optional[bool] = False
    ativa: Optional[bool] = True


class ConfiguracaoImpressoraUpdate(ConfiguracaoImpressoraCreate):
    pass


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def serializar_impressora(impressora):
    return {
        "id": impressora.id,
        "nome": impressora.nome,
        "descricao": impressora.descricao,
        "fabricante": impressora.fabricante,
        "modelo": impressora.modelo,
        "linguagem_impressao": impressora.linguagem_impressao,
        "resolucao_dpi": impressora.resolucao_dpi,
        "modo_midia": impressora.modo_midia,
        "largura": impressora.largura,
        "comprimento": impressora.comprimento,
        "deslocamento_vertical": impressora.deslocamento_vertical,
        "ajuste_parada": impressora.ajuste_parada,
        "velocidade": impressora.velocidade,
        "densidade": impressora.densidade,
        "parametros_especificos": impressora.parametros_especificos,
        "padrao": impressora.padrao,
        "ativa": impressora.ativa,
    }


# ==========================================
# 2. ROTAS E ROTINAS
# ==========================================

@printer_rp.get("/")
def listar_impressoras(db: Session = Depends(get_db)):
    impressoras = db.query(ConfiguracaoImpressora).all()
    return [serializar_impressora(imp) for imp in impressoras]


@printer_rp.get("/padrao")
def buscar_impressora_padrao(db: Session = Depends(get_db)):
    impressora = (
        db.query(ConfiguracaoImpressora)
        .filter(
            ConfiguracaoImpressora.padrao.is_(True),
            ConfiguracaoImpressora.ativa.is_(True),
        )
        .first()
    )

    if not impressora:
        raise HTTPException(
            status_code=404,
            detail="Nenhuma impressora padrão ativa foi encontrada."
        )

    return serializar_impressora(impressora)


# Mantida exatamente como você criou
def cadastrar_impressora_padrao(db: Session):
    impressora = (
        db.query(ConfiguracaoImpressora)
        .filter(
            ConfiguracaoImpressora.nome == "ZQ32-A0E04TL-00"
        )
        .first()
    )

    if impressora:
        return impressora

    impressora = ConfiguracaoImpressora(
        nome="ZQ32-A0E04TL-00",
        descricao="Impressora de etiquetas da expedição",
        fabricante="Zebra",
        modelo="ZQ320",
        linguagem_impressao="ZPL",
        resolucao_dpi=203,
        largura=560,
        comprimento=336,
        deslocamento_vertical=4,
        ajuste_parada=8,
        velocidade=None,
        densidade=None,
        parametros_especificos={
            "orientacao": "I",
            "modo_midia": "N",
            "ajuste_parada_comando": "TA"
        },
        padrao=True,
        ativa=True
    )

    db.add(impressora)
    db.commit()
    db.refresh(impressora)

    return impressora


@printer_rp.post("/", status_code=201)
def cadastrar_impressora(dados: ConfiguracaoImpressoraCreate, db: Session = Depends(get_db)):
    if dados.padrao:
        db.query(ConfiguracaoImpressora).update({ConfiguracaoImpressora.padrao: False})

    nova_impressora = ConfiguracaoImpressora(**dados.dict())

    db.add(nova_impressora)
    db.commit()
    db.refresh(nova_impressora)

    return {
        "status": "ok",
        "message": "Impressora cadastrada com sucesso!",
        "id": nova_impressora.id
    }


@printer_rp.put("/{impressora_id}")
def editar_impressora(impressora_id: int, dados: ConfiguracaoImpressoraUpdate, db: Session = Depends(get_db)):
    impressora = db.query(ConfiguracaoImpressora).filter(ConfiguracaoImpressora.id == impressora_id).first()

    if not impressora:
        raise HTTPException(status_code=404, detail="Impressora não encontrada.")

    if dados.padrao and not impressora.padrao:
        db.query(ConfiguracaoImpressora).update({ConfiguracaoImpressora.padrao: False})

    for key, value in dados.dict().items():
        setattr(impressora, key, value)

    db.commit()
    db.refresh(impressora)

    return {
        "status": "ok",
        "message": "Impressora atualizada com sucesso!",
        "id": impressora.id
    }