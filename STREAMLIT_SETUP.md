# Run the NEXUS AI Streamlit interface

The project already contained a complete NEXUS AI Streamlit interface in `app.py`,
but every line was commented out. This version restores that interface and adds
the missing Streamlit and Plotly dependencies.

## 1. Create and activate a virtual environment

```bash
python -m venv .venv
# Windows PowerShell
.venv\\Scripts\\Activate.ps1
# macOS/Linux
source .venv/bin/activate
```

## 2. Install dependencies

```bash
pip install -r requirements.txt
```

## 3. Configure environment variables

Review `config/settings.py` and the project's existing Databricks/LLM configuration.
Set the required credentials and endpoints in your local `.env` file (do not commit
secrets). The interface imports the LangGraph assistant and Databricks query helpers,
so those services must be configured for connected features.

## 4. Start Streamlit

Run this command from the `data-quality-assistant` project root:

```bash
streamlit run app.py
```

Streamlit will print a local URL, usually http://localhost:8501.

## Notes

- The app includes the NEXUS AI dark dashboard, dataset selection, data/quality
  views, SQL tools, and the LangGraph chat interface already authored in the project.
- Databricks-backed features require valid Databricks configuration and access.
- Use the built-in sample dataset option for the sample-data experience where supported.
