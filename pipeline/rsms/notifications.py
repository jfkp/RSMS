"""Notifications: formatage du rapport d'audit en HTML pour envoi par email."""

from datetime import datetime


def format_audit_report_html(results, pipeline_name="RSMS Classic Pipeline", run_id=None):
    """Formate les resultats d'audit en rapport HTML pour envoi par email.

    Args:
        results: Dict avec les cles suivantes (toutes optionnelles):
            - 'bronze_match_rates': DataFrame (relation, join_key, total_keys, matched, unmatched, match_pct)
            - 'bronze_cardinality': DataFrame (table_name, column_name, total_rows, distinct_keys, status)
            - 'bronze_duplicate_files': Tuple (DataFrame, has_duplicates)
            - 'silver_match_rates': DataFrame
            - 'silver_cardinality': DataFrame
        pipeline_name: Nom du pipeline (affiche dans le titre)
        run_id: Identifiant du run (optionnel)

    Returns:
        String HTML du rapport complet
    """
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    run_info = f" — Run: {run_id}" if run_id else ""

    # --- Styles CSS ---
    html = f"""<!DOCTYPE html>
<html>
<head><meta charset="utf-8">
<style>
  body {{ font-family: Arial, sans-serif; margin: 20px; color: #333; }}
  h1 {{ color: #1B3A5C; border-bottom: 2px solid #E8792F; padding-bottom: 8px; }}
  h2 {{ color: #E8792F; margin-top: 30px; }}
  table {{ border-collapse: collapse; width: 100%; margin: 10px 0; font-size: 13px; }}
  th {{ background-color: #1B3A5C; color: white; padding: 8px 12px; text-align: left; }}
  td {{ padding: 6px 12px; border-bottom: 1px solid #ddd; }}
  tr:nth-child(even) {{ background-color: #f9f9f9; }}
  .ok {{ color: #2e7d32; font-weight: bold; }}
  .warning {{ color: #e65100; font-weight: bold; }}
  .error {{ color: #c62828; font-weight: bold; }}
  .summary {{ background: #f5f5f5; padding: 15px; border-radius: 5px; margin: 15px 0; }}
  .footer {{ margin-top: 30px; font-size: 11px; color: #999; }}
</style>
</head>
<body>
<h1>{pipeline_name} — Rapport d'Audit</h1>
<div class="summary">
  <strong>Date:</strong> {now}{run_info}
</div>
"""

    # --- Section Bronze Match Rates ---
    if 'bronze_match_rates' in results and results['bronze_match_rates'] is not None:
        df = results['bronze_match_rates']
        rows = df.collect()
        html += "<h2>A) Bronze — Match Rates</h2>\n<table>\n"
        html += "<tr><th>Relation</th><th>Join Key</th><th>Total</th><th>Matched</th><th>Unmatched</th><th>Match %</th></tr>\n"
        for r in rows:
            pct = r['match_pct'] or 0
            css = 'ok' if pct == 100 else ('warning' if pct >= 80 else 'error')
            html += f"<tr><td>{r['relation']}</td><td>{r['join_key']}</td><td>{r['total_keys']}</td>"
            html += f"<td>{r['matched']}</td><td>{r['unmatched']}</td>"
            html += f"<td class='{css}'>{pct}%</td></tr>\n"
        html += "</table>\n"

    # --- Section Bronze Cardinality ---
    if 'bronze_cardinality' in results and results['bronze_cardinality'] is not None:
        df = results['bronze_cardinality']
        rows = df.collect()
        html += "<h2>B) Bronze — Cardinalite</h2>\n<table>\n"
        html += "<tr><th>Table</th><th>Colonne</th><th>Total Rows</th><th>Distinct Keys</th><th>Status</th></tr>\n"
        for r in rows:
            css = 'ok' if 'UNIQUE' in r['status'] else 'warning'
            html += f"<tr><td>{r['table_name']}</td><td>{r['column_name']}</td>"
            html += f"<td>{r['total_rows']}</td><td>{r['distinct_keys']}</td>"
            html += f"<td class='{css}'>{r['status']}</td></tr>\n"
        html += "</table>\n"

    # --- Section Bronze Duplicate Files ---
    if 'bronze_duplicate_files' in results and results['bronze_duplicate_files'] is not None:
        df_dup, has_dup = results['bronze_duplicate_files']
        rows = df_dup.collect()
        status_icon = "WARNING" if has_dup else "OK"
        html += f"<h2>D) Bronze — Detection Doublons Fichiers [{status_icon}]</h2>\n<table>\n"
        html += "<tr><th>Fichier Source</th><th>Total Rows</th><th>Distinct Rows</th><th>Nb Chargements</th><th>Status</th></tr>\n"
        for r in rows:
            css = 'warning' if 'WARNING' in r['status'] else 'ok'
            html += f"<tr><td>{r['_source_filename']}</td><td>{r['total_rows']}</td>"
            html += f"<td>{r['distinct_rows']}</td><td>{int(r['nb_chargements'])}</td>"
            html += f"<td class='{css}'>{r['status']}</td></tr>\n"
        html += "</table>\n"

    # --- Section Silver Match Rates ---
    if 'silver_match_rates' in results and results['silver_match_rates'] is not None:
        df = results['silver_match_rates']
        rows = df.collect()
        html += "<h2>Silver — Match Rates</h2>\n<table>\n"
        html += "<tr><th>Relation</th><th>Join Key</th><th>Total</th><th>Matched</th><th>Unmatched</th><th>Match %</th></tr>\n"
        for r in rows:
            pct = r['match_pct'] or 0
            css = 'ok' if pct == 100 else ('warning' if pct >= 80 else 'error')
            html += f"<tr><td>{r['relation']}</td><td>{r['join_key']}</td><td>{r['total_keys']}</td>"
            html += f"<td>{r['matched']}</td><td>{r['unmatched']}</td>"
            html += f"<td class='{css}'>{pct}%</td></tr>\n"
        html += "</table>\n"

    # --- Section Silver Cardinality ---
    if 'silver_cardinality' in results and results['silver_cardinality'] is not None:
        df = results['silver_cardinality']
        rows = df.collect()
        html += "<h2>Silver — Cardinalite</h2>\n<table>\n"
        html += "<tr><th>Table</th><th>Colonne</th><th>Total Rows</th><th>Distinct Keys</th><th>Status</th></tr>\n"
        for r in rows:
            css = 'ok' if 'UNIQUE' in r['status'] else 'warning'
            html += f"<tr><td>{r['table_name']}</td><td>{r['column_name']}</td>"
            html += f"<td>{r['total_rows']}</td><td>{r['distinct_keys']}</td>"
            html += f"<td class='{css}'>{r['status']}</td></tr>\n"
        html += "</table>\n"

    # --- Footer ---
    html += f"""
<div class="footer">
  Rapport genere automatiquement par {pipeline_name}.<br>
  Environnement: Azure Databricks | Timestamp: {now}
</div>
</body></html>"""

    return html


def get_overall_status(results):
    """Determine le statut global du pipeline a partir des resultats d'audit.

    Args:
        results: Meme dict que format_audit_report_html

    Returns:
        Tuple (status, message):
        - status: 'OK', 'WARNING', ou 'ERROR'
        - message: Description resumee des problemes detectes
    """
    issues = []

    # Verifier les doublons bronze
    if 'bronze_duplicate_files' in results and results['bronze_duplicate_files'] is not None:
        _, has_dup = results['bronze_duplicate_files']
        if has_dup:
            issues.append("Fichier(s) charge(s) en double dans bronze")

    # Verifier les match rates (bronze ou silver < 100%)
    for key in ['bronze_match_rates', 'silver_match_rates']:
        if key in results and results[key] is not None:
            rows = results[key].collect()
            for r in rows:
                if r['match_pct'] is not None and r['match_pct'] < 100:
                    issues.append(f"{r['relation']}: {r['match_pct']}% match")

    if not issues:
        return 'OK', 'Tous les controles sont passes avec succes.'
    elif any('double' in i.lower() for i in issues):
        return 'WARNING', '; '.join(issues)
    else:
        return 'WARNING', '; '.join(issues)
