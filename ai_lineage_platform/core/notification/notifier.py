import sqlite3
import json
import smtplib
import os
import hashlib
import logging
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication

# Configuration
DB_PATH = "notifications.db"
COOLDOWN_HOURS = int(os.getenv("ALERT_COOLDOWN_HOURS", 4))
SMTP_HOST = os.getenv("SMTP_HOST", "localhost")
SMTP_PORT = int(os.getenv("SMTP_PORT", 25))
# Support both standard and provided env var names
SMTP_USER = os.getenv("SMTP_USER") or os.getenv("SMTP_USERNAME")
SMTP_PASS = os.getenv("SMTP_PASS") or os.getenv("SMTP_PASSWORD")
SMTP_USE_TLS = os.getenv("SMTP_USE_TLS", "False").lower() in ("true", "1", "yes")

SENDER_EMAIL = os.getenv("SENDER_EMAIL", "alerts@dataplatform.com")
RECIPIENTS = os.getenv("ALERT_RECIPIENTS", "data-team@example.com").split(",")

# Setup Logging
logger = logging.getLogger(__name__)

# Suppress verbose logs from third-party libraries
logging.getLogger("azure").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger("msrest").setLevel(logging.WARNING)

class AlertManager:
    def __init__(self, db_path=DB_PATH):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize SQLite database for deduplication."""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS sent_alerts (
                    incident_id TEXT PRIMARY KEY,
                    incident_hash TEXT,
                    table_name TEXT,
                    failure_type TEXT,
                    sent_at TIMESTAMP
                )
            """)
            # Index for faster lookups
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_hash_time ON sent_alerts (incident_hash, sent_at)")
            conn.commit()
            conn.close()
        except Exception as e:
            logger.error(f"Failed to initialize database: {e}")

    def _get_incident_hash(self, table_name, failure_type, rca_summary):
        """Generate a unique hash for the incident based on key attributes."""
        # Normalize inputs
        raw_str = f"{table_name}|{failure_type}|{rca_summary}"
        return hashlib.sha256(raw_str.encode()).hexdigest()

    def _is_duplicate(self, incident_hash):
        """Check if a similar alert was sent within the cooldown period."""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # Check for recent alerts with same hash
            cooldown_time = datetime.now() - timedelta(hours=COOLDOWN_HOURS)
            cursor.execute("""
                SELECT incident_id FROM sent_alerts 
                WHERE incident_hash = ? AND sent_at > ?
            """, (incident_hash, cooldown_time))
            
            result = cursor.fetchone()
            conn.close()
            return result is not None
        except Exception as e:
            logger.error(f"DB Check Failed: {e}")
            return False # Fail safe: send alert if DB fails

    def _log_alert(self, incident_id, incident_hash, table_name, failure_type):
        """Log the sent alert to the database."""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO sent_alerts (incident_id, incident_hash, table_name, failure_type, sent_at)
                VALUES (?, ?, ?, ?, ?)
            """, (incident_id, incident_hash, table_name, failure_type, datetime.now()))
            conn.commit()
            conn.close()
        except Exception as e:
            logger.error(f"Failed to log alert: {e}")

    def send_email(self, incident_data, full_report_json):
        """Send an email with the incident details."""
        if not SMTP_HOST or SMTP_HOST == "localhost":
            logger.warning(f"SMTP not configured. Skipping email for {incident_data['incident_id']}. (Simulated Send)")
            return True

        msg = MIMEMultipart()
        msg['From'] = SENDER_EMAIL
        msg['To'] = ", ".join(RECIPIENTS)
        subject = f"[IMP] Data Incident: {incident_data['failure_type']} - root cause analysis"
        msg['Subject'] = subject

        # Format evidence and suggested fixes for HTML
        evidence_html = "".join([f"<li>{e}</li>" for e in incident_data.get('evidence', [])])
        fixes_html = "".join([f"<li>{f}</li>" for f in incident_data.get('suggested_fixes', [])])
        impacted_tables = ", ".join(incident_data['impacted'].get('end_tables', []))
        impacted_reports = ", ".join(incident_data['impacted'].get('powerbi_reports', []))

        body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; color: #333;">
            <h2 style="color: #d9534f;">🚨 Data Incident Alert: {incident_data['failure_type']}</h2>
            <p><strong>Incident ID:</strong> {incident_data['incident_id']}</p>
            <p><strong>Root Activity:</strong> {incident_data['root_activity']}</p>
            <p><strong>Freshness Risk Score:</strong> {incident_data['freshness_risk_score']}</p>
            
            <table border="1" cellpadding="10" style="border-collapse: collapse; width: 100%;">
                <tr style="background-color: #f2f2f2;">
                    <th align="left">RCA Summary</th>
                </tr>
                <tr>
                    <td>{incident_data['rca_summary']}</td>
                </tr>
            </table>

            <h3>Evidence</h3>
            <ul>{evidence_html}</ul>
            
            <h3>Impact Assessment</h3>
            <ul>
                <li><strong>Domains:</strong> {", ".join(incident_data['impacted'].get('domains', []))}</li>
                <li><strong>Subdomains:</strong> {", ".join(incident_data['impacted'].get('subdomains', []))}</li>
                <li><strong>End Tables Impacted:</strong> {impacted_tables or "None"}</li>
                <li><strong>PowerBI Reports Impacted:</strong> {impacted_reports or "None"}</li>
            </ul>

            <h3>Suggested Fixes</h3>
            <ul>{fixes_html}</ul>
            
            <p><strong>Links:</strong><br>
            Lineage Graph: <a href="{incident_data['links']['lineage_graph']}">View Graph</a><br>
            PR Stub: <a href="{incident_data['links']['pr_stub']}">View PR</a></p>
            
            <hr>
            <p style="font-size: 0.8em; color: #777;">Generated by AI-Driven Lineage Platform - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
        </body>
        </html>
        """
        msg.attach(MIMEText(body, 'html'))

        # Attach JSON
        part = MIMEApplication(json.dumps(incident_data, indent=2), Name=f"incident_{incident_data['incident_id']}.json")
        part['Content-Disposition'] = f'attachment; filename="incident_{incident_data["incident_id"]}.json"'
        msg.attach(part)

        try:
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
                server.set_debuglevel(0) # Set to 1 for debug output
                if SMTP_USE_TLS:
                    server.starttls()
                if SMTP_USER and SMTP_PASS:
                    server.login(SMTP_USER, SMTP_PASS)
                server.send_message(msg)
            logger.info(f"Email successfully sent to {RECIPIENTS} for {incident_data['incident_id']}")
            return True
        except Exception as e:
            logger.error(f"Failed to send email via {SMTP_HOST}:{SMTP_PORT} : {e}")
            return False

    def process_alerts(self, impact_file="impact_analysis.json"):
        """Main entry point to process the impact analysis file and send alerts."""
        if not os.path.exists(impact_file):
            logger.warning(f"Impact file {impact_file} not found.")
            return

        with open(impact_file, 'r') as f:
            try:
                impact_data = json.load(f)
            except json.JSONDecodeError:
                logger.error("Invalid JSON in impact file.")
                return

        # Filter for non-healthy items
        alerts_processed = 0
        for item in impact_data:
            status = item.get('status', 'HEALTHY')
            if status == 'HEALTHY':
                continue

            table_name = item.get('table_name', 'Unknown')
            failure_type = item.get('failure_bucket', 'Unknown')
            rca_summary = item.get('rca_summary', 'No details')
            
            # Deduplication
            incident_hash = self._get_incident_hash(table_name, failure_type, rca_summary)
            if self._is_duplicate(incident_hash):
                logger.info(f"Skipping duplicate alert for {table_name} ({failure_type})")
                continue

            # Generate Incident ID: inc_YYYYMMDD_HHMM
            timestamp = datetime.now()
            incident_id = f"inc_{timestamp.strftime('%Y%m%d_%H%M')}_{os.urandom(2).hex()}"
            
            # Construct Incident Data in requested format
            incident = {
                "incident_id": incident_id,
                "root_activity": f"{item.get('pipeline', 'Unknown')} / {item.get('activity', 'Unknown')}",
                "table_name": table_name, # Kept for internal tracking/logging
                "failure_type": failure_type,
                "rca_summary": rca_summary,
                "evidence": [rca_summary], # Using RCA summary as primary evidence
                "freshness_risk_score": round(item.get('freshness_risk', 0) / 100.0, 2),
                "impacted": {
                    "domains": [item.get('domain', 'Unknown')],
                    "subdomains": [item.get('subdomain', 'Unknown')],
                    "end_tables": item.get('downstream_tables', []),
                    "powerbi_reports": [r.get('report_name') for r in item.get('impacted_reports', []) if isinstance(r, dict)]
                },
                "suggested_fixes": [item.get('suggested_remediation', 'N/A')],
                "links": {
                    "lineage_graph": "https://dataplatform.com/lineage", # Placeholder
                    "pr_stub": "https://dev.azure.com/remediation" # Placeholder
                }
            }

            # Send Alert
            if self.send_email(incident, item):
                self._log_alert(incident_id, incident_hash, table_name, failure_type)
                alerts_processed += 1

        logger.info(f"Alert processing complete. Sent {alerts_processed} new alerts.")

if __name__ == "__main__":
    # Test Run
    notifier = AlertManager()
    notifier.process_alerts()
