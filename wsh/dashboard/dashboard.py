from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session
from sqlalchemy import text
from datetime import date, timedelta

from connection.db_connection import SessionLocal

dashboard_rp = APIRouter()


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@dashboard_rp.get("/dados")
def dashboard_dados(
    periodo: int = Query(30, ge=7, le=365),
    db: Session = Depends(get_db)
):
    try:
        # Total de registros
        total_registros = db.execute(text("""
            SELECT COUNT(*)
            FROM inventario
        """)).scalar() or 0

        # Total atualizado
        total_atualizados = db.execute(text("""
            SELECT COUNT(*)
            FROM inventario
            WHERE data_atualizacao IS NOT NULL
        """)).scalar() or 0

        total_nao_atualizados = (
            total_registros - total_atualizados
        )

        # Última atualização
        ultima_atualizacao = db.execute(text("""
            SELECT MAX(data_atualizacao)
            FROM inventario
        """)).scalar()

        # Atualizações por dia
        data_inicio = date.today() - timedelta(days=periodo - 1)

        registros = db.execute(text("""
            SELECT
                DATE(data_atualizacao) AS data,
                COUNT(*) AS total
            FROM inventario
            WHERE data_atualizacao IS NOT NULL
              AND DATE(data_atualizacao) >= :data_inicio
            GROUP BY DATE(data_atualizacao)
            ORDER BY DATE(data_atualizacao)
        """), {
            "data_inicio": data_inicio
        }).fetchall()

        atualizacoes_dict = {
            str(item.data): item.total
            for item in registros
        }

        labels = []
        valores = []

        for i in range(periodo):
            dia = data_inicio + timedelta(days=i)
            dia_str = dia.strftime("%Y-%m-%d")

            labels.append(dia.strftime("%d/%m"))
            valores.append(atualizacoes_dict.get(dia_str, 0))

        # Últimas atualizações
        ultimas = db.execute(text("""
            SELECT
                PN,
                Position,
                Description,
                Contagem_1,
                Contagem_2,
                Contagem_3,
                data_atualizacao
            FROM inventario
            WHERE data_atualizacao IS NOT NULL
            ORDER BY data_atualizacao DESC
            LIMIT 10
        """)).mappings().all()

        ultimas_atualizacoes = []

        for item in ultimas:
            data = item["data_atualizacao"]

            ultimas_atualizacoes.append({
                "pn": str(item["PN"] or ""),
                "position": str(item["Position"] or ""),
                "description": str(item["Description"] or ""),
                "contagem_1": item["Contagem_1"],
                "contagem_2": item["Contagem_2"],
                "contagem_3": item["Contagem_3"],
                "data_atualizacao": (
                    data.isoformat() if data else None
                )
            })

        return {
            "status": "sucesso",
            "total_registros": total_registros,
            "total_atualizados": total_atualizados,
            "total_nao_atualizados": total_nao_atualizados,
            "ultima_atualizacao": (
                ultima_atualizacao.isoformat()
                if ultima_atualizacao else None
            ),
            "atualizacoes_por_periodo": {
                "labels": labels,
                "valores": valores
            },
            "ultimas_atualizacoes": ultimas_atualizacoes
        }

    except Exception as e:
        print(f"[DASHBOARD] Erro: {e}")
        return {
            "status": "erro",
            "mensagem": "Erro ao carregar dashboard."
        }