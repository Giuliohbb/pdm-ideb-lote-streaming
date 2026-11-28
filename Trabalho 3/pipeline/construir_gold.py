"""Construtor da gold de streaming em micro-lotes (Cloud Run Job ou Cloud Shell).

Por que micro-lote e não mensagem a mensagem? A linha da gold só existe quando as cinco
fontes de uma escola chegaram, e a parte de docentes é uma agregação de dezenas de linhas.
Isso é processamento com estado. Em vez de manter estado num serviço, cada ciclo:

  1. executa um MERGE que lê as views de consolidação (deduplicação + agregação, as mesmas
     regras da fase 1), seleciona as escolas completas e estáveis (nada novo chegou nos
     últimos --atraso segundos, uma marca d'água simples) e insere ou atualiza a gold;
     uma escola que recebe um dado tardio ganha uma nova versão (versao + 1);
  2. opcionalmente, roda o modelo em produção (BigQuery ML) nas versões ainda não preditas
     e grava em predicoes_ideb_stream;
  3. (Trabalho 3) publica cada escola que entrou ou mudou de versão neste ciclo como um evento
     "escola_pronta" no tópico --topico-prontas. O Dataflow consome esse tópico, chama a API de
     predição no Cloud Run e grava a predição na silver/gold de predições.

Uso:
  python construir_gold.py --projeto P --dataset trabalho_pdm                 # um ciclo
  python construir_gold.py --projeto P --loop 30 --duracao 3600              # ciclo a cada 30 s por 1 h
  python construir_gold.py --projeto P --modelo modelo_ideb --loop 30        # com predição
  python construir_gold.py --projeto P --mostrar-sql                         # só imprime o SQL
  python construir_gold.py --projeto P --loop 30 --topico-prontas ideb-escolas-prontas   # Trabalho 3
  python construir_gold.py --projeto P --topico-prontas ideb-escolas-prontas --republicar  # reprocessa tudo
"""
from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone

import esquema as E
import sql_gold as S


def _log(msg: str, **campos) -> None:
    print(json.dumps({"severity": "INFO", "message": msg, **campos}, ensure_ascii=False, default=str), flush=True)


def ciclo(cli, ref, atraso: int, modelo: str | None) -> dict:
    t0 = time.time()
    job = cli.query(S.merge_gold(ref, atraso))
    job.result()
    st = job.dml_stats
    res = {"gold_inseridas": st.inserted_row_count if st else job.num_dml_affected_rows,
           "gold_atualizadas": st.updated_row_count if st else None,
           "bytes_processados": job.total_bytes_processed}
    if modelo:
        jp = cli.query(S.merge_predicoes(ref, modelo))
        jp.result()
        sp = jp.dml_stats
        res["predicoes_novas"] = sp.inserted_row_count if sp else jp.num_dml_affected_rows
        res["predicoes_atualizadas"] = sp.updated_row_count if sp else None
    res["segundos"] = round(time.time() - t0, 1)
    return res


def sql_prontas(ref) -> str:
    return f"""SELECT * EXCEPT (_hash, origem, primeira_carga_em)
FROM {ref(E.TABELA_GOLD_STREAM)}
WHERE atualizado_em > @desde
ORDER BY atualizado_em, id_escola"""


def publicar_prontas(cli, ref, pub, topico: str, desde: datetime) -> tuple[int, datetime]:
    """Publica as escolas da gold com atualizado_em > desde e devolve (quantidade, nova marca).

    O MERGE grava o mesmo atualizado_em (CURRENT_TIMESTAMP) em todas as linhas que inseriu ou
    atualizou no ciclo, então a marca "maior atualizado_em já publicado" separa os ciclos sem
    deixar escola para trás. O evento_id (escola-ano-versão) torna o reenvio idempotente: o MERGE
    da gold_predicoes_ideb fica com uma linha por escola, ano e versão.
    """
    from google.cloud import bigquery
    cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("desde", "TIMESTAMP", desde)])
    linhas = list(cli.query(sql_prontas(ref), job_config=cfg).result())
    futuros, marca = [], desde
    for r in linhas:
        escola = {c: r[c] for c in E.GOLD_COLUNAS}
        evento = {
            "tipo": "escola_pronta",
            "evento_id": f"{r['id_escola']}-{r['ano']}-v{r['versao']}",
            "id_escola": r["id_escola"], "ano": r["ano"], "versao_gold": r["versao"],
            "gold_atualizado_em": r["atualizado_em"].isoformat(),
            "origem": "gold-ideb",
            "escola": escola,
        }
        dados = json.dumps(evento, ensure_ascii=False, default=str).encode("utf-8")
        futuros.append(pub.publish(topico, dados, tipo="escola_pronta", id_escola=str(r["id_escola"]),
                                   versao_gold=str(r["versao"]), origem="gold-ideb"))
        marca = max(marca, r["atualizado_em"])
    for f in futuros:
        f.result(timeout=60)
    return len(linhas), marca


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--projeto", default=os.environ.get("PROJETO"))
    ap.add_argument("--dataset", default=os.environ.get("DATASET", "trabalho_pdm"))
    ap.add_argument("--atraso", type=int, default=int(os.environ.get("ATRASO_SEGUNDOS", "20")),
                    help="segundos sem novidade para considerar a escola estável (marca d'água)")
    ap.add_argument("--modelo", default=os.environ.get("MODELO", ""),
                    help="nome do modelo BigQuery ML para predizer (vazio = sem predição)")
    ap.add_argument("--loop", type=int, default=int(os.environ.get("LOOP_SEGUNDOS", "0")),
                    help="intervalo entre ciclos; 0 = um único ciclo")
    ap.add_argument("--duracao", type=int, default=int(os.environ.get("DURACAO_SEGUNDOS", "3600")),
                    help="tempo máximo em modo loop")
    ap.add_argument("--topico-prontas", default=os.environ.get("TOPICO_PRONTAS", ""),
                    help="(T3) tópico onde publicar as escolas prontas; vazio = não publica")
    ap.add_argument("--publicar-desde-minutos", type=int, default=int(os.environ.get("PUBLICAR_DESDE_MINUTOS", "0")),
                    help="(T3) ao iniciar, publica também o que mudou nos últimos N minutos")
    ap.add_argument("--republicar", action="store_true",
                    help="(T3) publica todas as escolas da gold de streaming uma vez e sai (reprocessamento)")
    ap.add_argument("--mostrar-sql", action="store_true")
    args = ap.parse_args()

    if not args.projeto:
        ap.error("informe --projeto ou a variável PROJETO")
    ref = S.ref_bigquery(args.projeto, args.dataset)
    if args.mostrar_sql:
        print(S.merge_gold(ref, args.atraso), ";\n")
        if args.modelo:
            print(S.merge_predicoes(ref, args.modelo), ";")
        return

    from google.cloud import bigquery
    cli = bigquery.Client(project=args.projeto)
    pub = topico = None
    marca = datetime.now(timezone.utc) - timedelta(minutes=args.publicar_desde_minutos)
    if args.topico_prontas:
        from google.cloud import pubsub_v1
        pub = pubsub_v1.PublisherClient()
        topico = pub.topic_path(args.projeto, args.topico_prontas)
        if args.republicar:
            qtd, _ = publicar_prontas(cli, ref, pub, topico, datetime(1970, 1, 1, tzinfo=timezone.utc))
            _log("republicacao concluida", escolas_publicadas=qtd, topico=args.topico_prontas)
            return
    fim = time.time() + args.duracao
    n = 0
    while True:
        n += 1
        try:
            res = ciclo(cli, ref, args.atraso, args.modelo or None)
            if pub:
                res["escolas_publicadas"], marca = publicar_prontas(cli, ref, pub, topico, marca)
            _log(f"ciclo {n} concluido", ciclo=n, **res, em=datetime.now(timezone.utc))
        except Exception as exc:  # um ciclo com erro não derruba o loop
            _log(f"ciclo {n} falhou", ciclo=n, erro=str(exc))
            if not args.loop:
                raise
        if not args.loop or time.time() + args.loop > fim:
            break
        time.sleep(args.loop)


if __name__ == "__main__":
    main()
