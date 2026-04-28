"""pytest_md_report.py — Plugin pytest : rapport Markdown + envoi email.

Usage:
    import pytest
    from mocks.pytest_md_report import MarkdownReport

    md = MarkdownReport("/path/to/report.md", title="My Test Run")
    pytest.main([...], plugins=[md])

    # Envoi email après les tests :
    md.send_email(
        to=["team@arcelormittal.com"],
        smtp_host="smtp.office365.com",
        smtp_port=587,
        smtp_user="noreply@arcelormittal.com",
        smtp_password="***",           # ou via env var SMTP_PASSWORD
    )

    # Ou avec des variables d'environnement :
    #   SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASSWORD, SMTP_FROM
    md.send_email(to=["team@arcelormittal.com"])
"""

import os
import re
import time
import smtplib
from datetime import datetime, timezone
from collections import defaultdict
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.base import MIMEBase
from email import encoders
from pathlib import Path


# ======================================================================
#  Markdown → HTML (léger, sans dépendance externe)
# ======================================================================

def md_to_html(md_text: str) -> str:
    """Convertit un sous-ensemble de Markdown en HTML."""
    # Strip ANSI escape codes from failure messages
    md_text = re.sub(r'\x1b\[[0-9;]*m', '', md_text)

    html_lines = []
    in_code = False
    in_table = False
    in_list = False
    table_header_done = False

    for line in md_text.split("\n"):
        # --- Code blocks
        if line.strip().startswith("```"):
            if in_code:
                html_lines.append("</code></pre>")
                in_code = False
            else:
                html_lines.append('<pre style="background:#f4f4f4;padding:12px;'
                                  'border-radius:4px;overflow-x:auto;font-size:13px;">'
                                  "<code>")
                in_code = True
            continue
        if in_code:
            html_lines.append(line)
            continue

        # --- Close list if not a list item
        if in_list and not line.strip().startswith("* "):
            html_lines.append("</ul>")
            in_list = False

        # --- Close table if not a table row
        if in_table and not line.strip().startswith("|"):
            html_lines.append("</tbody></table>")
            in_table = False
            table_header_done = False

        # --- Headers
        if line.startswith("### "):
            html_lines.append(f'<h3 style="margin-top:20px;">{_inline(line[4:])}</h3>')
        elif line.startswith("## "):
            html_lines.append(f'<h2 style="color:#333;border-bottom:1px solid #ddd;'
                              f'padding-bottom:6px;margin-top:24px;">{_inline(line[3:])}</h2>')
        elif line.startswith("# "):
            html_lines.append(f'<h1 style="color:#1a1a1a;">{_inline(line[2:])}</h1>')

        # --- Blockquote
        elif line.startswith("> "):
            html_lines.append(f'<blockquote style="border-left:4px solid #0078d4;'
                              f'padding:8px 16px;color:#555;margin:12px 0;">'
                              f'{_inline(line[2:])}</blockquote>')

        # --- Table
        elif line.strip().startswith("|"):
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            # Skip separator row (| --- | --- |)
            if all(c.replace("-", "").replace(":", "").strip() == "" for c in cells):
                continue
            if not in_table:
                html_lines.append('<table style="border-collapse:collapse;width:100%;'
                                  'margin:12px 0;font-size:14px;">')
                html_lines.append("<thead><tr>")
                for c in cells:
                    html_lines.append(f'<th style="border:1px solid #ddd;padding:8px 12px;'
                                      f'background:#f0f0f0;text-align:left;">{_inline(c)}</th>')
                html_lines.append("</tr></thead><tbody>")
                in_table = True
                table_header_done = True
            else:
                html_lines.append("<tr>")
                for c in cells:
                    html_lines.append(f'<td style="border:1px solid #ddd;'
                                      f'padding:6px 12px;">{_inline(c)}</td>')
                html_lines.append("</tr>")

        # --- List items
        elif line.strip().startswith("* "):
            if not in_list:
                html_lines.append('<ul style="margin:8px 0;">')
                in_list = True
            content = line.strip()[2:]
            html_lines.append(f"<li>{_inline(content)}</li>")

        # --- Empty line
        elif line.strip() == "":
            pass

        # --- Paragraph
        else:
            html_lines.append(f"<p>{_inline(line)}</p>")

    # Close open tags
    if in_code:
        html_lines.append("</code></pre>")
    if in_list:
        html_lines.append("</ul>")
    if in_table:
        html_lines.append("</tbody></table>")

    body = "\n".join(html_lines)
    return (
        '<!DOCTYPE html><html><head><meta charset="utf-8">'
        '<style>body{font-family:Segoe UI,Arial,sans-serif;max-width:960px;'
        'margin:20px auto;padding:0 20px;color:#1a1a1a;line-height:1.6;}'
        '</style></head><body>\n'
        f'{body}\n'
        '</body></html>'
    )


def _inline(text: str) -> str:
    """Inline markdown: **bold**, `code`, emojis pass through."""
    text = re.sub(r'\*\*(.+?)\*\*', r'<strong>\1</strong>', text)
    text = re.sub(r'`([^`]+)`', r'<code style="background:#f0f0f0;padding:2px 5px;'
                  r'border-radius:3px;font-size:13px;">\1</code>', text)
    return text


# ======================================================================
#  Email sender
# ======================================================================

def send_report_email(
    md_path: str,
    to: list[str],
    subject: str | None = None,
    smtp_host: str | None = None,
    smtp_port: int | None = None,
    smtp_user: str | None = None,
    smtp_password: str | None = None,
    from_addr: str | None = None,
    use_tls: bool = True,
):
    """Envoie le rapport .md par email (HTML + pièce jointe .md).

    Les paramètres SMTP peuvent être passés en arguments ou via
    variables d'environnement : SMTP_HOST, SMTP_PORT, SMTP_USER,
    SMTP_PASSWORD, SMTP_FROM.
    """
    smtp_host     = smtp_host     or os.environ.get("SMTP_HOST", "smtp.office365.com")
    smtp_port     = smtp_port     or int(os.environ.get("SMTP_PORT", "587"))
    smtp_user     = smtp_user     or os.environ.get("SMTP_USER", "")
    smtp_password = smtp_password or os.environ.get("SMTP_PASSWORD", "")
    from_addr     = from_addr     or os.environ.get("SMTP_FROM", smtp_user)

    md_file = Path(md_path)
    md_text = md_file.read_text(encoding="utf-8")
    html_body = md_to_html(md_text)

    # Extract title from first # line
    first_line = md_text.split("\n")[0]
    title = first_line.lstrip("# ").strip() if first_line.startswith("#") else md_file.stem
    if subject is None:
        subject = f"📋 {title}"

    msg = MIMEMultipart("mixed")
    msg["Subject"] = subject
    msg["From"]    = from_addr
    msg["To"]      = ", ".join(to)

    # --- HTML body
    html_part = MIMEText(html_body, "html", "utf-8")
    msg.attach(html_part)

    # --- .md attachment
    attachment = MIMEBase("text", "markdown")
    attachment.set_payload(md_text.encode("utf-8"))
    encoders.encode_base64(attachment)
    attachment.add_header(
        "Content-Disposition", "attachment", filename=md_file.name,
    )
    msg.attach(attachment)

    # --- Send
    with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as server:
        if use_tls:
            server.starttls()
        if smtp_user and smtp_password:
            server.login(smtp_user, smtp_password)
        server.sendmail(from_addr, to, msg.as_string())

    print(f"📧 Rapport envoyé à {', '.join(to)}")


# ======================================================================
#  MarkdownReport — plugin pytest
# ======================================================================

class MarkdownReport:
    """Collecte les résultats pytest et écrit un rapport Markdown."""

    def __init__(self, output_path: str, title: str = "Test Report"):
        self.output_path = Path(output_path)
        self.title = title
        self.results = []          # (nodeid, outcome, duration, message)
        self.start_time = None
        self.end_time = None

    # -- hooks pytest -------------------------------------------------------

    def pytest_sessionstart(self, session):
        self.start_time = time.time()

    def pytest_runtest_logreport(self, report):
        """Capture chaque phase (setup/call/teardown)."""
        if report.when == "call":
            msg = ""
            if report.failed:
                msg = str(report.longrepr).strip()
            self.results.append((
                report.nodeid,
                report.outcome,      # "passed", "failed", "skipped"
                report.duration,
                msg,
            ))
        elif report.when == "setup" and report.failed:
            msg = str(report.longrepr).strip()
            self.results.append((report.nodeid, "error", report.duration, msg))
        elif report.when == "call" and report.skipped:
            pass  # déjà capturé ci-dessus
        elif report.when == "setup" and report.skipped:
            msg = str(report.longrepr).strip() if report.longrepr else ""
            self.results.append((report.nodeid, "skipped", report.duration, msg))

    def pytest_sessionfinish(self, session, exitstatus):
        self.end_time = time.time()
        self._write_report(exitstatus)

    # -- génération du markdown ----------------------------------------------

    def _write_report(self, exitstatus):
        passed  = [r for r in self.results if r[1] == "passed"]
        failed  = [r for r in self.results if r[1] == "failed"]
        errors  = [r for r in self.results if r[1] == "error"]
        skipped = [r for r in self.results if r[1] == "skipped"]
        total   = len(self.results)
        duration = (self.end_time or time.time()) - (self.start_time or time.time())

        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

        lines = []
        a = lines.append

        # --- Header
        a(f"# {self.title}")
        a(f"")
        a(f"> Généré le **{now}** en **{duration:.1f}s**")
        a(f"")

        # --- Summary badge-style
        status_icon = "✅" if (len(failed) + len(errors)) == 0 else "❌"
        a(f"## Résumé {status_icon}")
        a(f"")
        a(f"| Indicateur | Valeur |")
        a(f"| --- | --- |")
        a(f"| Total tests | **{total}** |")
        a(f"| Passed | **{len(passed)}** ✅ |")
        a(f"| Failed | **{len(failed)}** {chr(10060) if failed else ''} |")
        a(f"| Errors | **{len(errors)}** {chr(10060) if errors else ''} |")
        a(f"| Skipped | **{len(skipped)}** {chr(9888)+chr(65039) if skipped else ''} |")
        a(f"| Durée | **{duration:.1f}s** |")
        a(f"| Exit code | **{exitstatus}** |")
        a(f"")

        # --- Per-file breakdown
        by_file = defaultdict(lambda: {"passed": 0, "failed": 0, "error": 0, "skipped": 0})
        for nodeid, outcome, dur, msg in self.results:
            filepath = nodeid.split("::")[0]
            by_file[filepath][outcome] += 1

        a(f"## Détail par fichier")
        a(f"")
        a(f"| Fichier | Passed | Failed | Error | Skipped | Total |")
        a(f"| --- | --- | --- | --- | --- | --- |")
        for filepath, counts in sorted(by_file.items()):
            t = sum(counts.values())
            a(f"| `{filepath}` | {counts['passed']} | {counts['failed']} | {counts['error']} | {counts['skipped']} | {t} |")
        a(f"")

        # --- Detailed results
        a(f"## Détail des tests")
        a(f"")
        for nodeid, outcome, dur, msg in self.results:
            icon = {"passed": "✅", "failed": "❌", "error": "💥", "skipped": "⚠️"}.get(outcome, "❓")
            a(f"* {icon} `{nodeid}` ({dur:.2f}s)")
        a(f"")

        # --- Failures & errors detail
        problems = failed + errors
        if problems:
            a(f"## ❌ Détail des échecs")
            a(f"")
            for nodeid, outcome, dur, msg in problems:
                a(f"### `{nodeid}`")
                a(f"")
                a(f"**Statut** : {outcome} ({dur:.2f}s)")
                a(f"")
                # Truncate very long messages
                if len(msg) > 2000:
                    msg = msg[:2000] + "\n... (tronqué)"
                a(f"```")
                a(msg)
                a(f"```")
                a(f"")

        # --- Skipped detail
        if skipped:
            a(f"## ⚠️ Tests ignorés")
            a(f"")
            for nodeid, outcome, dur, msg in skipped:
                reason = msg.split("Skipped:")[-1].strip() if "Skipped:" in msg else msg
                a(f"* `{nodeid}` — {reason}")
            a(f"")

        # --- Write
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.output_path.write_text("\n".join(lines), encoding="utf-8")
        print(f"\n📝 Rapport Markdown écrit : {self.output_path}")

    # -- email ---------------------------------------------------------------

    def send_email(self, to: list[str], **kwargs):
        """Envoie le rapport par email. Voir send_report_email() pour les kwargs."""
        if not self.output_path.exists():
            raise FileNotFoundError(f"Rapport non trouvé : {self.output_path}")
        send_report_email(str(self.output_path), to=to, **kwargs)
