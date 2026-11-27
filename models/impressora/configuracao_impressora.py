from datetime import datetime, timezone

from sqlalchemy import (
    Column,
    Integer,
    String,
    Boolean,
    DateTime,
    JSON,
    UniqueConstraint,
)

from connection.db_connection import Base


class ConfiguracaoImpressora(Base):
    __tablename__ = "configuracao_impressora"

    __table_args__ = (UniqueConstraint("nome", name="uq_configuracao_impressora_nome", ),)

    id = Column(Integer, primary_key=True, index=True)

    # Identificação da impressora
    nome = Column(String(100), nullable=False)
    descricao = Column(String(150), nullable=True)

    fabricante = Column(String(50), nullable=False)
    modelo = Column(String(80), nullable=False)

    # Linguagem e características técnicas
    linguagem_impressao = Column( String(20), nullable=False, default="ZPL",)

    resolucao_dpi = Column(Integer, nullable=False, default=203)

    # Dimensões da etiqueta em pontos
    modo_midia = Column(String(1), nullable=False, default="W")
    largura = Column(Integer, nullable=False)
    comprimento = Column(Integer, nullable=False)

    # Ajustes de impressão
    deslocamento_vertical = Column(Integer, nullable=False, default=0)
    ajuste_parada = Column(Integer, nullable=False, default=0)

    velocidade = Column(Integer, nullable=True)
    densidade = Column(Integer, nullable=True)

    # Configurações específicas de cada linguagem
    parametros_especificos = Column(JSON, nullable=True)

    # Controle da configuração
    padrao = Column(Boolean, nullable=False, default=False)
    ativa = Column(Boolean, nullable=False, default=True)

    # Auditoria
    data_criacao = Column( DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc),)

    data_atualizacao = Column( DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc),
                        onupdate=lambda: datetime.now(timezone.utc),)