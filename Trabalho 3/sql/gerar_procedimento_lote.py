"""Gera sql/10_procedimento_lote.sql: o pipeline em lote (silver -> gold) do Trabalho 1 como um
procedimento armazenado, para o orquestrador disparar com um único CALL.

O procedimento é montado a partir dos próprios arquivos de lote/, então continua havendo uma única
fonte de verdade para o SQL do lote. As bronzes (cópias da Base dos Dados, ~134 milhões de linhas na
de docentes) e o treino do modelo ficam de fora de propósito: são caros e o modelo servido pela API
é o artefato versionado v2, que não deve mudar por baixo dela.

    python sql/gerar_procedimento_lote.py
"""
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
ARQUIVOS = [
    "lote/02_silver/silver_ideb_escola.sql",
    "lote/02_silver/silver_censo_escola.sql",
    "lote/02_silver/silver_indicadores_escola.sql",
    "lote/02_silver/silver_inse_escola.sql",
    "lote/02_silver/silver_censo_docente_agregado.sql",
    "lote/03_gold/gold_ideb_features.sql",
]


def main() -> None:
    corpo = []
    for rel in ARQUIVOS:
        sql = (RAIZ / rel).read_text(encoding="utf-8").strip()
        if not sql.endswith(";"):
            sql += ";"
        corpo.append(f"  -- ===== {rel} =====\n" + "\n".join("  " + l if l else "" for l in sql.splitlines()))
    texto = (
        "-- Arquivo gerado por sql/gerar_procedimento_lote.py a partir de lote/. Não edite à mão.\n"
        "-- Pipeline em lote do Trabalho 1 (silver -> gold) como procedimento, disparado pelo workflow 05 do n8n.\n"
        "--   bq query --use_legacy_sql=false < sql/10_procedimento_lote.sql\n"
        "--   CALL `platinum-avenue-505512-t5.trabalho_pdm.sp_lote_silver_gold`();\n\n"
        "CREATE OR REPLACE PROCEDURE `platinum-avenue-505512-t5.trabalho_pdm.sp_lote_silver_gold`()\n"
        "BEGIN\n" + "\n\n".join(corpo) + "\n\n"
        "  SELECT 'sp_lote_silver_gold' AS etapa, COUNT(*) AS linhas_gold, COUNT(DISTINCT ano) AS anos\n"
        "  FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_ideb_features`;\n"
        "END;\n"
    )
    (RAIZ / "sql" / "10_procedimento_lote.sql").write_text(texto, encoding="utf-8")
    print(f"sql/10_procedimento_lote.sql gerado com {len(ARQUIVOS)} scripts do lote")


if __name__ == "__main__":
    main()
