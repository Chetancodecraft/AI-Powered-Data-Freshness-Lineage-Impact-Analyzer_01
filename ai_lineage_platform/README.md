# AI Lineage & Impact Analyzer 🛡️

Production-grade SLA & Root Cause Analysis (RCA) control plane for Azure Data Factory, Databricks, and Unity Catalog.

## 📂 Project Structure

- `ingestion/`: API bridges for ADF, Databricks Jobs, and Unity Catalog Lineage.
- `rca/`: Core analysis engine (SLA prediction, lineage expansion, failure classification).
- `notifications/`: Alerting engine (SMTP/Email dispatch).
- `dashboard/`: Person-based Streamlit UI (Engineer vs. Business).
- `utils/`: Shared utilities (Auth provider, DB manager, Asset validator).
- `config/`: Environment-based settings and .env templates.

## 🚀 Getting Started

1. **Configure Environment**:
   Update `config/.env` with your Azure and Databricks credentials.

2. **Install Dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

3. **Run Monitor**:
   ```bash
   python main.py
   ```

4. **Launch Dashboard**:
   ```bash
   streamlit run dashboard/app.py
   ```

## 🛡️ Key Features
- **Auto-Refreshing Auth**: Automatically handles expired ADF tokens via CLI.
- **Strict Validation**: Skips non-existent assets to prevent phantom incidents.
- **Dynamic Lineage**: Resolves impacts in real-time using Unity Catalog API.
- **Dual Personas**: Separate views for technical RCA and business impact.
