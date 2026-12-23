
import streamlit as st
import plotly.graph_objects as go
import pandas as pd
import json
import os
import ast
import html
from datetime import datetime

from langchain_core.messages import HumanMessage, AIMessage, SystemMessage
from agent.graph import graph, run_workflow, resume_workflow
from config.settings import catalog_name, schema_name
from pipeline.sql_executor import execute_sql_query
from pipeline.snapshot_manager import update_snapshot_approval
from pipeline.data_query import (
    get_schema_tables,
    get_dataset_info,
    get_dataset_table,
    execute_select,
    quote_column,
)

# ============================================================
# 1. PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="NEXUS AI | Analytics Studio",
    page_icon="◈",
    layout="wide",
    initial_sidebar_state="expanded",
)

SAMPLE_DATASET_LABEL = "Sample Tickets (Built-in)"

# ============================================================
# 2. THEME
# ============================================================

st.markdown(
    """
    <style>

    /* MAIN APPLICATION */
    .stApp {
        background:
            radial-gradient(circle at 12% 5%, #10243b 0%, transparent 32%),
            radial-gradient(circle at 90% 12%, #082f49 0%, transparent 28%),
            #080d18;
        color: #e2e8f0;
    }

    [data-testid="stMainBlockContainer"] {
        max-width: 1800px;
        padding-top: 1.35rem;
        padding-bottom: 2rem;
    }

    /* SIDEBAR */
    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, #071426, #020617);
        border-right: 1px solid rgba(34,211,238,.22);
    }

    [data-testid="stSidebar"] * {
        color: #e2e8f0;
    }

    [data-testid="stSidebar"] [data-testid="stWidgetLabel"] p,
    [data-testid="stSidebar"] label,
    [data-testid="stSidebar"] h3 {
        color: #F8FAFC !important;
        font-weight: 700 !important;
    }

    /* SIDEBAR DATASET SELECTBOX */
    [data-testid="stSidebar"] [data-baseweb="select"] > div {
        background: #102B46 !important;
        border: 1px solid #22D3EE !important;
        border-radius: 9px !important;
    }

    [data-testid="stSidebar"] [data-baseweb="select"] *,
    [data-testid="stSidebar"] [data-baseweb="select"] input {
        color: #FFFFFF !important;
        -webkit-text-fill-color: #FFFFFF !important;
    }

    [data-testid="stSidebar"] [data-baseweb="select"] svg {
        fill: #FFFFFF !important;
    }

    /* ACTIVE DATASET CODE BOX */
    [data-testid="stSidebar"] [data-testid="stCode"],
    [data-testid="stSidebar"] [data-testid="stCode"] pre {
        background: #102B46 !important;
        border: 1px solid #22D3EE !important;
        border-radius: 9px !important;
    }

    [data-testid="stSidebar"] [data-testid="stCode"] code {
        color: #FFFFFF !important;
        -webkit-text-fill-color: #FFFFFF !important;
        font-weight: 700 !important;
        overflow-wrap: anywhere !important;
        white-space: pre-wrap !important;
    }

    /* SIDEBAR SYSTEM STATUS */
    [data-testid="stSidebar"] [data-testid="stAlert"],
    [data-testid="stSidebar"] [data-testid="stAlert"] > div {
        background: #102B46 !important;
        border: 1px solid #22D3EE !important;
        border-radius: 9px !important;
    }

    [data-testid="stSidebar"] [data-testid="stAlert"] *,
    [data-testid="stSidebar"] [data-testid="stAlert"] p {
        color: #FFFFFF !important;
        -webkit-text-fill-color: #FFFFFF !important;
        font-weight: 600 !important;
    }

    [data-testid="stSidebar"] [data-testid="stMarkdownContainer"] strong {
        color: #67E8F9 !important;
    }

    /* HEADINGS */
    h1, h2, h3, h4 {
        color: #f8fafc !important;
    }

    p, label, .stCaption {
        color: #cbd5e1;
    }

    /* HEADER */
    .nexus-header {
        display:flex;
        justify-content:space-between;
        align-items:center;
        gap:18px;
        padding:22px 25px;
        margin-bottom:18px;
        background:linear-gradient(
            110deg,
            rgba(8,47,73,.9),
            rgba(15,23,42,.96),
            rgba(23,37,84,.85)
        );
        border:1px solid rgba(34,211,238,.38);
        border-radius:16px;
        box-shadow:0 0 24px rgba(8,145,178,.12);
    }

    .nexus-brand {
        display:flex;
        align-items:center;
        gap:16px;
    }

    .nexus-logo {
        display:flex;
        align-items:center;
        justify-content:center;
        width:56px;
        height:56px;
        border-radius:14px;
        background:linear-gradient(135deg,#083344,#172554);
        border:1px solid #22d3ee;
        color:#22d3ee;
        font-size:30px;
    }

    .nexus-name {
        font-size:28px;
        font-weight:850;
        letter-spacing:2px;
        color:#f8fafc;
    }

    .nexus-subtitle {
        margin-top:3px;
        font-size:10px;
        letter-spacing:2px;
        color:#22d3ee;
    }

    .nexus-description {
        margin-top:7px;
        font-size:11px;
        color:#cbd5e1;
    }

    .nexus-status {
        text-align:right;
        padding:10px 14px;
        border-radius:10px;
        background:rgba(6,78,59,.3);
        border:1px solid rgba(52,211,153,.35);
    }

    .nexus-status-title {
        color:#34d399;
        font-size:11px;
        font-weight:700;
    }

    .nexus-status-subtitle {
        color:#cbd5e1;
        font-size:10px;
        margin-top:4px;
    }

    /* SECTION HEADINGS */
    .section-kicker {
        color:#22d3ee;
        font-size:10px;
        font-weight:700;
        letter-spacing:2px;
        margin-bottom:4px;
    }

    .section-title {
        color:#f8fafc;
        font-size:22px;
        font-weight:750;
    }

    .section-caption {
        color:#94a3b8;
        font-size:12px;
        margin-bottom:14px;
    }

    /* TABS */
    .stTabs [data-baseweb="tab-list"] {
        gap:9px;
        border-bottom:1px solid rgba(34,211,238,.2);
    }

    .stTabs [data-baseweb="tab"] {
        background:#111c2e;
        border:1px solid rgba(148,163,184,.15);
        border-radius:9px 9px 0 0;
        padding:11px 18px;
        color:#cbd5e1;
    }

    .stTabs [aria-selected="true"] {
        background:#0c3044 !important;
        border-bottom:2px solid #22d3ee !important;
        color:#22d3ee !important;
    }

    /* METRICS */
    [data-testid="stMetric"] {
        background:rgba(15,23,42,.85);
        border:1px solid rgba(34,211,238,.22);
        border-radius:12px;
        padding:14px;
    }

    [data-testid="stMetricLabel"] {
        color:#cbd5e1;
    }

    [data-testid="stMetricValue"] {
        color:#f8fafc;
    }

    [data-testid="stVerticalBlockBorderWrapper"] {
        border-color:rgba(34,211,238,.2) !important;
        border-radius:12px !important;
    }

    /* =====================================================
       ALL INPUT BOXES - BLUE BACKGROUND, WHITE TEXT
    ===================================================== */

    .stTextInput input,
    .stTextArea textarea,
    .stNumberInput input,
    [data-testid="stChatInput"] textarea,
    [data-testid="stDateInput"] input,
    [data-testid="stTimeInput"] input {
        background-color:#102B46 !important;
        color:#FFFFFF !important;
        -webkit-text-fill-color:#FFFFFF !important;
        caret-color:#22D3EE !important;
        border:1px solid #22D3EE !important;
        border-radius:9px !important;
    }

    /* SQL EDITOR */
    .stTextArea textarea {
        background:#102B46 !important;
        color:#FFFFFF !important;
        -webkit-text-fill-color:#FFFFFF !important;
        font-family:Consolas,monospace !important;
        font-size:13px !important;
    }

    /* PLACEHOLDERS */
    .stTextInput input::placeholder,
    .stTextArea textarea::placeholder,
    [data-testid="stChatInput"] textarea::placeholder {
        color:#CBD5E1 !important;
        -webkit-text-fill-color:#CBD5E1 !important;
        opacity:1 !important;
    }

    /* CHAT INPUT */
    [data-testid="stChatInput"] {
        background:#102B46 !important;
        border:1px solid #22D3EE !important;
        border-radius:10px !important;
    }

    [data-testid="stChatInput"] textarea {
        background:#102B46 !important;
        color:#FFFFFF !important;
        -webkit-text-fill-color:#FFFFFF !important;
    }

    /* MAIN DROPDOWNS */
    [data-baseweb="select"] > div {
        background:#102B46 !important;
        border:1px solid #22D3EE !important;
        border-radius:9px !important;
    }

    [data-baseweb="select"] input,
    [data-baseweb="select"] [role="combobox"],
    [data-baseweb="select"] [role="combobox"] * {
        color:#FFFFFF !important;
        -webkit-text-fill-color:#FFFFFF !important;
    }

    [data-baseweb="select"] svg {
        fill:#FFFFFF !important;
    }

    /* DROPDOWN MENU */
    [data-baseweb="popover"],
    [data-baseweb="menu"],
    [data-baseweb="popover"] > div {
        background:#102B46 !important;
    }

    [data-baseweb="popover"] [role="option"],
    [data-baseweb="menu"] [role="option"] {
        background:#102B46 !important;
        color:#FFFFFF !important;
    }

    [data-baseweb="popover"] [role="option"]:hover,
    [data-baseweb="menu"] [role="option"]:hover {
        background:#164E63 !important;
        color:#FFFFFF !important;
    }

    /* =====================================================
       IMPORTANT: STREAMLIT INFO / WARNING / SUCCESS BOXES
       Fixes the pale yellow, pale blue and pale green boxes.
    ===================================================== */

    [data-testid="stAlert"],
    [data-testid="stAlert"] > div {
        background:#102B46 !important;
        border:1px solid #22D3EE !important;
        border-radius:10px !important;
    }

    [data-testid="stAlert"] *,
    [data-testid="stAlert"] p,
    [data-testid="stAlert"] span,
    [data-testid="stAlert"] div {
        color:#FFFFFF !important;
        -webkit-text-fill-color:#FFFFFF !important;
    }

    /* ALERT ICONS */
    [data-testid="stAlert"] svg {
        fill:#67E8F9 !important;
        color:#67E8F9 !important;
    }

    /* CODE BOXES - ACTIVE DATASET AND SQL */
    [data-testid="stCode"],
    [data-testid="stCode"] pre,
    [data-testid="stCode"] code {
        background:#102B46 !important;
        color:#FFFFFF !important;
        -webkit-text-fill-color:#FFFFFF !important;
        border-radius:9px !important;
    }

    /* INPUT FOCUS */
    .stTextInput input:focus,
    .stTextArea textarea:focus,
    [data-testid="stChatInput"] textarea:focus {
        border:1px solid #67E8F9 !important;
        box-shadow:0 0 10px rgba(34,211,238,.35) !important;
    }

    /* BUTTONS */
    .stButton > button,
    .stDownloadButton > button {
        background:linear-gradient(135deg,#0891b2,#2563eb);
        color:white;
        border:1px solid #22d3ee;
        border-radius:9px;
        font-weight:650;
    }

    .stButton > button:hover,
    .stDownloadButton > button:hover {
        border-color:#67e8f9;
        box-shadow:0 0 14px rgba(34,211,238,.25);
    }

    /* CHAT MESSAGES */
    [data-testid="stChatMessage"] {
        background:rgba(15,23,42,.82);
        border:1px solid rgba(34,211,238,.2);
        border-radius:12px;
        padding:12px;
        margin-bottom:9px;
    }

    hr {
        border-color:rgba(34,211,238,.22);
    }

    footer, #MainMenu {
        visibility:hidden;
    }

    @media(max-width:700px) {
        .nexus-header {
            flex-direction:column;
            align-items:flex-start;
        }

        .nexus-status {
            text-align:left;
            width:100%;
        }
    }

    </style>
    """,
    unsafe_allow_html=True,
)


# ============================================================
# 3. SAMPLE DATA
# ============================================================

@st.cache_data
def get_sample_data():
    rows = [
        [1001, "Unable to login", "High", "Technical Support", "Open", "English", "2026-11-01", 0, 2],
        [1002, "Payment failed", "High", "Billing and Payments", "Closed", "English", "2026-11-02", 45, 4],
        [1003, "Product information", "Low", "Sales and Pre-Sales", "Open", "English", "2026-11-03", 0, 3],
        [1004, "Account locked", "Critical", "Technical Support", "Pending", "French", "2026-11-04", 120, None],
        [1005, "Refund request", "Medium", "Billing and Payments", "Closed", "English", "2026-11-05", 60, 5],
        [1006, "Application error", "High", "Technical Support", "Open", "Spanish", "2026-11-06", 0, 2],
        [1007, "Invoice correction", "Low", "Billing and Payments", "Closed", "English", "2026-11-07", 30, 4],
        [1008, "Subscription issue", "Medium", "Sales and Pre-Sales", "Pending", "German", "2026-11-08", 90, 3],
        [1009, "Server unavailable", "Critical", "Technical Support", "Open", "English", "2026-11-09", 0, None],
        [1010, "Wrong transaction", "High", "Billing and Payments", "Closed", "French", "2026-11-10", 75, 1],
        [1011, "Product demo", "Low", "Sales and Pre-Sales", "Closed", "English", "2026-11-11", 25, 5],
        [1012, "Password reset", "Medium", "Technical Support", "Pending", "Spanish", "2026-11-12", 50, 3],
        [1013, "Duplicate charge", "High", "Billing and Payments", "Open", "English", "2026-11-13", 0, 2],
        [1014, "Feature request", "Low", "Sales and Pre-Sales", "Closed", "German", "2026-11-14", 40, 4],
        [1015, "Network issue", "Critical", "Technical Support", "Open", "English", "2026-11-15", 0, None],
        [1016, "Billing clarification", "Medium", "Billing and Payments", "Closed", "French", "2026-11-16", 35, 4],
    ]

    columns = [
        "ticket_id", "subject", "priority", "queue", "status",
        "language", "created_date", "resolution_time", "satisfaction_score",
    ]

    df = pd.DataFrame(rows, columns=columns)
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)

    return df


# ============================================================
# 4. SESSION STATE
# ============================================================

defaults = {
    "chat_history": [],
    "langchain_messages": [],
    "table_names": [],
    "selected_dataset": SAMPLE_DATASET_LABEL,
    "manual_sql_result": None,
    "sql_editor_text": "",
    "workflow_result": None,
    "workflow_table": None,
}

for key, value in defaults.items():
    if key not in st.session_state:
        st.session_state[key] = value


# ============================================================
# 5. TABLE DISCOVERY
# ============================================================

def extract_table_names(result):
    names = []

    def walk(item):
        if isinstance(item, str):
            names.append(item)

        elif isinstance(item, dict):
            name = (
                item.get("table_name") or item.get("tableName")
                or item.get("name") or item.get("full_name")
                or item.get("fullName")
            )

            if name:
                names.append(str(name))

            for key in ("tables", "data", "results", "items"):
                if key in item:
                    walk(item[key])

        elif isinstance(item, (list, tuple)):
            for value in item:
                walk(value)

    walk(result)

    cleaned = []

    for name in names:
        name = name.strip()

        if not name or name.endswith("___online_index_view"):
            continue

        if name.startswith("event_log_"):
            continue

        if name not in cleaned:
            cleaned.append(name)

    return cleaned


def refresh_tables():
    try:
        st.session_state.table_names = extract_table_names(
            get_schema_tables()
        )

    except Exception as error:
        st.session_state.table_names = []
        st.error(f"Unable to load Databricks tables: {error}")


# ============================================================
# 6. DASHBOARD DATA LOADER
# ============================================================

@st.cache_data(ttl=30, show_spinner=False)
def load_dashboard_data(table_name):

    if table_name == SAMPLE_DATASET_LABEL:
        df = get_sample_data()

        schema = [
            {"column_name": col, "data_type": str(df[col].dtype)}
            for col in df.columns
        ]

        null_counts = {
            col: int(count)
            for col, count in df.isnull().sum().items()
        }

        chart_col = "priority"

        chart_df = (
            df[chart_col].fillna("(NULL)").astype(str)
            .value_counts().head(10).rename_axis("category")
            .reset_index(name="record_count")
        )

        return {
            "table_name": table_name,
            "total_rows": len(df),
            "total_columns": len(df.columns),
            "schema": schema,
            "preview": df.to_dict("records"),
            "null_counts": null_counts,
            "total_nulls": int(df.isnull().sum().sum()),
            "duplicate_count": int(df.duplicated().sum()),
            "duplicate_error": None,
            "chart_column": chart_col,
            "chart_data": chart_df.to_dict("records"),
            "last_updated": datetime.now().strftime(
                "%d %b %Y, %I:%M:%S %p"
            ),
            "source": "sample",
        }

    info = get_dataset_info(table_name)
    schema = info["columns"]

    full_table = get_dataset_table(table_name)
    total_rows = info["total_records"]

    preview = execute_select(
        f"SELECT * FROM {full_table} LIMIT 100"
    )

    null_counts = {}
    total_nulls = 0

    if schema:
        expressions = []

        for index, column in enumerate(schema):
            expressions.append(
                f"SUM(CASE WHEN {quote_column(column['column_name'])} IS NULL "
                f"THEN 1 ELSE 0 END) AS null_{index}"
            )

        null_result = execute_select(
            f"SELECT {', '.join(expressions)} FROM {full_table}"
        )

        if null_result:
            for index, column in enumerate(schema):
                count = int(
                    null_result[0].get(f"null_{index}") or 0
                )

                null_counts[column["column_name"]] = count
                total_nulls += count

    duplicate_count = None
    duplicate_error = None

    if schema:
        try:
            group_columns = ", ".join(
                quote_column(column["column_name"])
                for column in schema
            )

            duplicate_query = f"""
                SELECT COALESCE(SUM(duplicate_rows), 0) AS duplicate_count
                FROM (
                    SELECT COUNT(*) - 1 AS duplicate_rows
                    FROM {full_table}
                    GROUP BY {group_columns}
                    HAVING COUNT(*) > 1
                ) duplicate_records
            """

            duplicate_result = execute_select(duplicate_query)

            if duplicate_result:
                duplicate_count = int(
                    duplicate_result[0]["duplicate_count"] or 0
                )

        except Exception as error:
            duplicate_error = str(error)

    chart_column = None

    for column in schema:
        dtype = column["data_type"].lower()

        if any(
            token in dtype
            for token in ("string", "boolean", "date", "timestamp")
        ):
            chart_column = column["column_name"]
            break

    if chart_column is None:
        for column in schema:
            dtype = column["data_type"].lower()

            if any(
                token in dtype
                for token in (
                    "int", "bigint", "double", "float",
                    "decimal", "smallint"
                )
            ):
                chart_column = column["column_name"]
                break

    chart_data = []

    if chart_column:
        chart_query = f"""
            SELECT
                COALESCE(
                    CAST({quote_column(chart_column)} AS STRING),
                    '(NULL)'
                ) AS category,
                COUNT(*) AS record_count
            FROM {full_table}
            GROUP BY {quote_column(chart_column)}
            ORDER BY record_count DESC
            LIMIT 10
        """

        chart_data = execute_select(chart_query)

    return {
        "table_name": table_name,
        "total_rows": total_rows,
        "total_columns": len(schema),
        "schema": schema,
        "preview": preview,
        "null_counts": null_counts,
        "total_nulls": total_nulls,
        "duplicate_count": duplicate_count,
        "duplicate_error": duplicate_error,
        "chart_column": chart_column,
        "chart_data": chart_data,
        "last_updated": datetime.now().strftime(
            "%d %b %Y, %I:%M:%S %p"
        ),
        "source": "databricks",
    }


# ============================================================
# 7. CHART HELPERS
# ============================================================

def style_figure(fig, height=380):

    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(15,23,42,.8)",
        font=dict(color="#F1F5F9"),
        height=height,
        margin=dict(l=15, r=15, t=55, b=45),
        xaxis=dict(
            gridcolor="rgba(148,163,184,.12)",
            color="#CBD5E1"
        ),
        yaxis=dict(
            gridcolor="rgba(148,163,184,.12)",
            color="#CBD5E1"
        ),
    )

    return fig



# ============================================================
# TABLE REPORTING AND SNAPSHOT COMPARISON
# ============================================================

SNAPSHOT_FILE = os.path.join(os.path.dirname(__file__), "data", "table_report_snapshots.json")


def infer_table_category(table_name, schema):
    """Infer a business category from table and column names (heuristic)."""
    text = " ".join([str(table_name)] + [str(c.get("column_name", "")) for c in schema]).lower()
    categories = {
        "Customer": ["customer", "client", "contact", "loyalty", "account_holder"],
        "Sales": ["sales", "order", "invoice", "revenue", "transaction", "purchase"],
        "Finance": ["finance", "payment", "billing", "ledger", "balance", "cost", "expense"],
        "Product & Inventory": ["product", "sku", "inventory", "stock", "warehouse", "shipment"],
        "Human Resources": ["employee", "staff", "payroll", "department", "salary", "recruit"],
        "Marketing": ["campaign", "marketing", "lead", "click", "impression", "conversion"],
        "Operations": ["operation", "ticket", "incident", "task", "workflow", "service"],
    }
    scores = {category: sum(1 for term in terms if term in text) for category, terms in categories.items()}
    best = max(scores, key=scores.get)
    return best if scores[best] else "General / Unclassified"


def read_report_snapshots():
    try:
        with open(SNAPSHOT_FILE, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
            return payload if isinstance(payload, dict) else {}
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {}


def save_report_snapshot(table_name, report):
    os.makedirs(os.path.dirname(SNAPSHOT_FILE), exist_ok=True)
    snapshots = read_report_snapshots()
    snapshots.setdefault(table_name, []).append(report)
    with open(SNAPSHOT_FILE, "w", encoding="utf-8") as handle:
        json.dump(snapshots, handle, indent=2, ensure_ascii=False)


def build_table_report(data):
    rows = int(data.get("total_rows") or 0)
    columns = int(data.get("total_columns") or 0)
    cells = rows * columns
    nulls = int(data.get("total_nulls") or 0)
    duplicates = data.get("duplicate_count")
    completeness = (100.0 * (cells - nulls) / cells) if cells else 100.0
    duplicate_rate = (100.0 * int(duplicates) / rows) if rows and duplicates is not None else None
    score = completeness if duplicate_rate is None else max(0.0, completeness - duplicate_rate)
    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "table_name": data["table_name"],
        "category": infer_table_category(data["table_name"], data.get("schema", [])),
        "total_rows": rows,
        "total_columns": columns,
        "total_nulls": nulls,
        "duplicate_rows": duplicates,
        "completeness_pct": round(completeness, 2),
        "duplicate_rate_pct": round(duplicate_rate, 2) if duplicate_rate is not None else None,
        "quality_score": round(score, 2),
    }


def display_table_report(data):
    report = build_table_report(data)
    st.markdown("#### Business classification")
    st.info(f"**Category:** {report['category']}  ·  *Inferred from table and column names; please verify.*")

    st.markdown("#### Current quality report")
    a, b, c, d = st.columns(4)
    a.metric("Quality score*", f"{report['quality_score']:.2f}%")
    b.metric("Completeness", f"{report['completeness_pct']:.2f}%")
    c.metric("Missing cells", f"{report['total_nulls']:,}")
    d.metric("Duplicate rows", "Unavailable" if report["duplicate_rows"] is None else f"{report['duplicate_rows']:,}")
    st.caption("*Indicative score = completeness minus duplicate-row rate. Validity and accuracy are not scored unless explicit business rules are configured.")

    issue_rows = []
    for column, count in data.get("null_counts", {}).items():
        if count:
            issue_rows.append({"Column": column, "Issue": "Missing values", "Count": int(count), "Severity": "High" if count / max(report["total_rows"], 1) >= .2 else "Medium"})
    if report["duplicate_rows"]:
        issue_rows.append({"Column": "(whole table)", "Issue": "Duplicate rows", "Count": int(report["duplicate_rows"]), "Severity": "High"})
    if issue_rows:
        st.markdown("#### Detected issues")
        st.dataframe(pd.DataFrame(issue_rows), width="stretch", hide_index=True)
    else:
        st.success("No missing-value or duplicate-row issues detected by the available checks.")

    snapshots = read_report_snapshots().get(data["table_name"], [])
    previous = snapshots[-1] if snapshots else None
    st.markdown("#### Previous report comparison")
    if previous:
        metrics = [
            ("Quality score", "quality_score", "%"),
            ("Completeness", "completeness_pct", "%"),
            ("Total rows", "total_rows", ""),
            ("Missing cells", "total_nulls", ""),
            ("Duplicate rows", "duplicate_rows", ""),
        ]
        comparison = []
        for label, key, suffix in metrics:
            old, new = previous.get(key), report.get(key)
            if old is None or new is None:
                delta = "N/A"
            else:
                delta_value = new - old
                delta = f"{delta_value:+,.2f}{suffix}" if suffix == "%" else f"{delta_value:+,}"
            comparison.append({"Metric": label, "Previous": old if old is not None else "N/A", "Current": new if new is not None else "N/A", "Change": delta})
        st.caption(f"Previous snapshot: {previous.get('timestamp', 'Unknown time')}")
        st.dataframe(pd.DataFrame(comparison), width="stretch", hide_index=True)
        old_score = previous.get("quality_score")
        if old_score is not None:
            delta = report["quality_score"] - old_score
            if delta > 0:
                st.success(f"Quality score improved by {delta:.2f} percentage points.")
            elif delta < 0:
                st.warning(f"Quality score decreased by {abs(delta):.2f} percentage points.")
            else:
                st.info("Quality score is unchanged from the previous snapshot.")
    else:
        st.info("No saved report exists for this table yet. Save a snapshot to enable comparison on the next run.")

    if st.button("Save current report as comparison snapshot", key=f"save_report_{data['table_name']}", type="primary"):
        save_report_snapshot(data["table_name"], report)
        st.success("Report snapshot saved. The next saved report for this table will be compared against it.")


def display_dashboard(table_name):

    st.markdown(
        '<div class="section-kicker">WORKSPACE / OVERVIEW</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<div class="section-title">Dataset overview</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<div class="section-caption">Monitor table volume, structure, completeness and distribution.</div>',
        unsafe_allow_html=True,
    )

    try:
        with st.spinner("Loading selected dataset..."):
            data = load_dashboard_data(table_name)

        status_col, time_col = st.columns([2, 3])

        with status_col:
            if data["source"] == "sample":
                st.warning("SAMPLE DATA · LOCAL PREVIEW")
            else:
                st.success("LIVE DATA · DATABRICKS")

        with time_col:
            st.caption(f"Last refreshed: {data['last_updated']}")

        if data["source"] == "sample":
            st.info(
                "This built-in sample dataset is stored locally "
                "and is not uploaded to Databricks."
            )

        k1, k2, k3, k4 = st.columns(4)

        k1.metric("Total records", f"{data['total_rows']:,}")
        k2.metric("Columns", f"{data['total_columns']:,}")
        k3.metric("Null values", f"{data['total_nulls']:,}")

        k4.metric(
            "Duplicate rows",
            f"{data['duplicate_count']:,}"
            if data["duplicate_count"] is not None
            else "Unavailable",
        )

        tab_overview, tab_preview, tab_schema, tab_quality, tab_report = st.tabs(
            ["Distribution", "Data preview", "Schema", "Data quality", "Report & comparison"]
        )

        with tab_overview:

            left, right = st.columns(2)

            chart_records = data.get("chart_data") or []

            if chart_records:
                chart_df = pd.DataFrame(chart_records)

                labels = chart_df["category"].astype(str).tolist()
                values = chart_df["record_count"].tolist()

                with left:
                    fig = go.Figure(
                        go.Bar(
                            x=labels,
                            y=values,
                            marker_color="#0891B2",
                            text=values,
                            textposition="auto",
                        )
                    )

                    fig.update_layout(
                        title=f"Records by {data['chart_column']}",
                        yaxis_title="Records"
                    )

                    st.plotly_chart(
                        style_figure(fig),
                        width="stretch",
                        key=f"overview_bar_{table_name}"
                    )

                with right:
                    fig = go.Figure(
                        go.Pie(
                            labels=labels,
                            values=values,
                            hole=.48,
                            textinfo="label+percent"
                        )
                    )

                    fig.update_layout(
                        title=f"Share by {data['chart_column']}"
                    )

                    st.plotly_chart(
                        style_figure(fig),
                        width="stretch",
                        key=f"overview_pie_{table_name}"
                    )

            else:
                st.info(
                    "No suitable category column was found "
                    "for distribution charts."
                )

            st.markdown("#### Null values by column")

            nonzero = {
                k: v
                for k, v in data["null_counts"].items()
                if v > 0
            }

            if nonzero:
                fig = go.Figure(
                    go.Bar(
                        x=list(nonzero.keys()),
                        y=list(nonzero.values()),
                        marker_color="#F59E0B",
                        text=list(nonzero.values()),
                        textposition="auto",
                    )
                )

                fig.update_layout(yaxis_title="Null count")

                st.plotly_chart(
                    style_figure(fig, 330),
                    width="stretch",
                    key=f"nulls_{table_name}"
                )

            else:
                st.success("No null values found.")

        with tab_preview:

            preview_df = pd.DataFrame(data.get("preview") or [])

            if not preview_df.empty:
                st.dataframe(
                    preview_df,
                    width="stretch",
                    hide_index=True,
                    height=430
                )

                st.caption(f"Showing {len(preview_df)} records.")

                st.download_button(
                    "Download preview CSV",
                    preview_df.to_csv(index=False).encode("utf-8"),
                    file_name="nexus_table_preview.csv",
                    mime="text/csv",
                    key=f"preview_download_{table_name}",
                )

            else:
                st.info("No records returned for this table.")

        with tab_schema:

            schema_rows = []
            for item in data.get("schema") or []:
                if isinstance(item, dict):
                    schema_rows.append({
                        "Column name": item.get("column_name") or item.get("name") or item.get("COLUMN_NAME") or "",
                        "Data type": item.get("data_type") or item.get("type") or item.get("DATA_TYPE") or "",
                    })
                elif isinstance(item, (list, tuple)):
                    schema_rows.append({
                        "Column name": item[0] if len(item) > 0 else "",
                        "Data type": item[1] if len(item) > 1 else "",
                    })

            schema_df = pd.DataFrame(schema_rows, columns=["Column name", "Data type"])

            if not schema_df.empty:
                st.dataframe(
                    schema_df,
                    width="stretch",
                    hide_index=True
                )

            else:
                st.info("Schema information is unavailable.")

        with tab_quality:

            total_cells = data["total_rows"] * data["total_columns"]

            completeness = (
                (total_cells - data["total_nulls"]) / total_cells * 100
                if total_cells else 100.0
            )

            q1, q2 = st.columns(2)

            q1.metric("Data completeness", f"{completeness:.2f}%")
            q2.metric("Missing values", f"{data['total_nulls']:,}")

            st.progress(
                max(0.0, min(completeness / 100, 1.0))
            )

            null_df = pd.DataFrame(
                [
                    {"Column": col, "Null count": count}
                    for col, count in data["null_counts"].items()
                ]
            )

            if not null_df.empty:
                st.dataframe(
                    null_df,
                    width="stretch",
                    hide_index=True
                )

            if data["duplicate_count"] is not None:

                if data["duplicate_count"] == 0:
                    st.success("No duplicate rows detected.")

                else:
                    st.warning(
                        f"{data['duplicate_count']:,} duplicate rows detected."
                    )

            elif data["duplicate_error"]:
                st.warning(
                    "Duplicate calculation was unavailable for this table."
                )

        with tab_report:
            display_table_report(data)

    except Exception as error:

        st.error(f"Unable to load dashboard data: {error}")

        st.info(
            "Check your Databricks connection, table permissions, "
            "and selected table."
        )


# ============================================================
# 8. SQL RESULTS + VISUALIZATION
# ============================================================

def _sql_result_to_dataframe(records, columns=None):
    """Convert SQL executor rows to a DataFrame without changing source column names."""
    columns = list(columns or [])

    if records is None:
        records = []

    if isinstance(records, dict):
        records = [records]

    if not isinstance(records, (list, tuple)):
        return pd.DataFrame()

    if not records:
        return pd.DataFrame(columns=columns)

    first = records[0]

    # Databricks SQL executors commonly return a list of dictionaries.
    if isinstance(first, dict):
        df = pd.DataFrame(records)
        # Preserve actual result keys. Only reorder when the requested labels
        # are genuinely present; reindexing with mismatched labels loses data.
        if columns and all(column in df.columns for column in columns):
            df = df.loc[:, columns]
        return df

    # Some connectors return tuples/lists with a separate column-name array.
    if isinstance(first, (list, tuple)):
        if columns and len(columns) == len(first):
            return pd.DataFrame(records, columns=columns)
        return pd.DataFrame(records)

    # A single-column result may be returned as a flat list.
    if columns and len(columns) == 1:
        return pd.DataFrame({columns[0]: list(records)})

    return pd.DataFrame(records)


def display_sql_results(result, key_prefix="sql_result"):
    """Render SQL execution output safely, including Delta columns with spaces/symbols."""
    if not isinstance(result, dict):
        st.error("The SQL executor returned an unexpected result.")
        st.caption(f"Returned value type: {type(result).__name__}")
        return

    status = str(result.get("status", "")).upper()

    if status == "SUCCESS":
        records = result.get("records")
        if records is None:
            records = result.get("rows") or result.get("data") or []

        columns = result.get("columns") or result.get("column_names") or []
        df = _sql_result_to_dataframe(records, columns)
        returned = result.get("returned_rows", len(df))

        a, b, c = st.columns(3)
        a.metric("Rows returned", f"{int(returned):,}" if str(returned).isdigit() else str(returned))
        b.metric("Query type", result.get("query_type", "READ"))

        elapsed = result.get("execution_time_seconds")
        c.metric(
            "Execution time",
            f"{elapsed:.2f}s" if isinstance(elapsed, (int, float)) else "—"
        )

        if result.get("query"):
            with st.expander("View executed SQL"):
                st.code(result["query"], language="sql")

        if not df.empty:
            # Do not sanitize/rename columns here: retain their exact Databricks labels.
            st.dataframe(
                df,
                width="stretch",
                hide_index=True,
                height=380
            )
            st.download_button(
                "Download query results (CSV)",
                df.to_csv(index=False).encode("utf-8-sig"),
                file_name="nexus_query_results.csv",
                mime="text/csv",
                key=f"{key_prefix}_download",
            )
            display_query_visualization(
                {**result, "records": df.to_dict("records")},
                key_prefix=f"{key_prefix}_visual"
            )
        else:
            st.info("Query completed successfully but returned no rows.")

        if result.get("truncated"):
            st.warning(
                "The returned results were limited. Add a WHERE clause "
                "or reduce the result size."
            )

    elif status == "CONFIRMATION_REQUIRED":
        st.warning(result.get("message", "This operation requires confirmation."))
        if result.get("query"):
            st.code(result["query"], language="sql")

    else:
        st.error(
            result.get("error") or result.get("message") or "SQL execution failed."
        )
        if result.get("query"):
            with st.expander("View submitted SQL"):
                st.code(result["query"], language="sql")


def display_query_visualization(result, key_prefix="query_chart"):

    records = result.get("records")
    if records is None:
        records = result.get("rows") or result.get("data") or []

    if not records:
        return

    columns = result.get("columns") or result.get("column_names") or []
    df = _sql_result_to_dataframe(records, columns)

    if len(df.columns) == 0:
        return

    st.markdown("#### Visualization builder")

    numeric_cols = df.select_dtypes(
        include=["number"]
    ).columns.tolist()

    c1, c2, c3 = st.columns(3)

    with c1:
        chart_type = st.selectbox(
            "Chart type",
            ["Bar", "Line", "Pie", "Scatter"],
            key=f"{key_prefix}_type",
        )

    with c2:
        x_col = st.selectbox(
            "Category / X axis",
            df.columns.tolist(),
            key=f"{key_prefix}_x"
        )

    with c3:
        y_options = (
            numeric_cols
            if numeric_cols
            else df.columns.tolist()
        )

        y_col = st.selectbox(
            "Value / Y axis",
            y_options,
            key=f"{key_prefix}_y"
        )

    if chart_type == "Pie":

        values = pd.to_numeric(
            df[y_col],
            errors="coerce"
        ).fillna(0)

        fig = go.Figure(
            go.Pie(
                labels=df[x_col].astype(str),
                values=values,
                hole=.4
            )
        )

    elif chart_type == "Scatter":

        if x_col not in numeric_cols or y_col not in numeric_cols:
            st.warning(
                "For a scatter plot, choose numeric columns for both axes."
            )
            return

        fig = go.Figure(
            go.Scatter(
                x=df[x_col],
                y=df[y_col],
                mode="markers",
                marker=dict(size=9, color="#22D3EE"),
            )
        )

    elif y_col not in numeric_cols:

        st.warning("Choose a numeric column for the Y axis.")
        return

    elif chart_type == "Line":

        fig = go.Figure(
            go.Scatter(
                x=df[x_col].astype(str),
                y=df[y_col],
                mode="lines+markers",
                line=dict(color="#22D3EE", width=3),
            )
        )

    else:

        fig = go.Figure(
            go.Bar(
                x=df[x_col].astype(str),
                y=df[y_col],
                marker_color="#0891B2",
            )
        )

    fig.update_layout(
        title=f"{y_col} by {x_col}",
        xaxis_title=x_col,
        yaxis_title=y_col
    )

    st.plotly_chart(
        style_figure(fig, 420),
        width="stretch",
        key=f"{key_prefix}_plot"
    )


# ============================================================
# 9. AI TOOL OUTPUT HELPERS
# ============================================================

def parse_tool_output(content):

    if isinstance(content, (dict, list)):
        return content

    if not isinstance(content, str):
        return None

    try:
        return json.loads(content)

    except Exception:
        try:
            return ast.literal_eval(content)

        except Exception:
            return None


def find_dict_with_keys(data, required_keys):

    if isinstance(data, dict):

        if all(key in data for key in required_keys):
            return data

        for value in data.values():
            found = find_dict_with_keys(value, required_keys)

            if found is not None:
                return found

    elif isinstance(data, list):

        for item in data:
            found = find_dict_with_keys(item, required_keys)

            if found is not None:
                return found

    return None


def create_chart_specs(data):

    charts = []

    if not isinstance(data, (dict, list)):
        return charts

    null_data = find_dict_with_keys(
        data,
        ["null_values"]
    )

    if null_data and isinstance(null_data.get("null_values"), dict):

        values = {
            key: value
            for key, value in null_data["null_values"].items()
            if isinstance(value, (int, float))
        }

        if values:
            charts.append({
                "title": "Null value distribution",
                "labels": list(values.keys()),
                "values": list(values.values()),
            })

    summary = find_dict_with_keys(
        data,
        [
            "matched",
            "count_mismatches",
            "missing_in_gold",
            "extra_in_gold"
        ]
    )

    if summary:

        charts.append({
            "title": "Aggregation validation results",
            "labels": [
                "Matched",
                "Count mismatches",
                "Missing in gold",
                "Extra in gold"
            ],
            "values": [
                summary.get("matched", 0),
                summary.get("count_mismatches", 0),
                summary.get("missing_in_gold", 0),
                summary.get("extra_in_gold", 0),
            ],
        })

    return charts


def display_charts(data, key_prefix="agent"):

    charts = create_chart_specs(data)

    for index, chart in enumerate(charts):

        st.markdown(f"#### {chart['title']}")

        fig = go.Figure(
            go.Bar(
                x=chart["labels"],
                y=chart["values"],
                marker_color="#0891B2",
                text=chart["values"],
                textposition="auto",
            )
        )

        st.plotly_chart(
            style_figure(fig, 320),
            width="stretch",
            key=f"{key_prefix}_{index}",
        )



# ============================================================
# 10A. COMPLETE DATA QUALITY WORKFLOW
# ============================================================

def _plain(value):
    """Convert workflow/Pydantic values into display-safe Python values."""
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _workflow_initial_state(table_name):
    return {
        "source_type": "DATABRICKS_TABLE",
        "source_name": table_name,
        "table_name": table_name,
        "catalog": catalog_name,
        "schema_name": schema_name,
        "workflow_status": "STARTED",
        "approval_status": "NOT_REQUIRED",
        "approval_required": False,
        "errors": [],
    }


def _display_git_style_comparison(state):
    """Render snapshot changes as a compact, Git-like review table."""
    comparison = (
        state.get("comparison_results")
        or state.get("comparison_result")
        or {}
    )
    if not isinstance(comparison, dict) or not comparison:
        st.info("No snapshot comparison has been produced yet.")
        return

    comparison_status = str(
        comparison.get("status") or state.get("comparison_status") or "UNKNOWN"
    ).upper()

    if comparison_status == "FIRST_SNAPSHOT":
        st.info(
            "This is the first approved snapshot. There is no previous "
            "version to compare. Future approved versions will appear here."
        )
        return

    value_comparison = comparison.get("value_comparison") or {}
    if not isinstance(value_comparison, dict):
        value_comparison = {}

    inserted = value_comparison.get("inserted_records")
    deleted = value_comparison.get("deleted_records")
    modified = value_comparison.get("modified_records")

    st.markdown("#### Version change summary")
    metric_cols = st.columns(4)
    metric_cols[0].metric("New records", inserted if inserted is not None else "—")
    metric_cols[1].metric("Removed records", deleted if deleted is not None else "—")
    metric_cols[2].metric("Modified records", modified if modified is not None else "—")
    metric_cols[3].metric("Comparison status", comparison_status)

    snapshot_info = comparison.get("snapshot_information") or {}
    if snapshot_info:
        st.caption(
            f"Previous: {snapshot_info.get('previous_snapshot_id', '—')}  |  "
            f"Current: {snapshot_info.get('current_snapshot_id', '—')}"
        )

    changes = value_comparison.get("changes") or []
    diff_rows = []
    for change in changes:
        if not isinstance(change, dict):
            continue
        record_key = change.get("key")
        changed_fields = change.get("changed_fields") or {}
        if not isinstance(changed_fields, dict):
            continue
        for column_name, values in changed_fields.items():
            values = values if isinstance(values, dict) else {}
            diff_rows.append({
                "Change": "MODIFIED",
                "Record key": json.dumps(_plain(record_key), ensure_ascii=False),
                "Column": str(column_name),
                "Previous value": values.get("previous_value"),
                "Current value": values.get("current_value"),
            })

    st.markdown("#### Changed values")
    if diff_rows:
        st.dataframe(
            pd.DataFrame(diff_rows),
            width="stretch",
            hide_index=True,
            height=min(520, 90 + 38 * len(diff_rows)),
        )
        st.caption(
            f"Showing {len(diff_rows)} changed field(s) from the comparison sample. "
            "The full comparison and counts are calculated in Databricks."
        )
    elif any(value is not None and value > 0 for value in (inserted, deleted, modified)):
        st.info(
            "Changes were detected, but no modified-field sample was returned. "
            "The summary counts above are still available."
        )
    elif comparison_status in {"NO_CHANGES", "SUCCESS"}:
        st.success("No record-level changes were detected.")
    elif comparison_status == "REVIEW_REQUIRED":
        st.warning(value_comparison.get("message") or "Business-key review is required before record comparison can finish.")
    else:
        st.caption("No changed field samples are available.")

    # Show schema changes in a separate, compact table.
    column_comparison = comparison.get("column_comparison") or {}
    datatype_comparison = comparison.get("datatype_comparison") or {}
    schema_rows = []
    for column in column_comparison.get("added_columns") or []:
        schema_rows.append({"Change": "ADDED COLUMN", "Column": str(column)})
    for column in column_comparison.get("removed_columns") or []:
        schema_rows.append({"Change": "REMOVED COLUMN", "Column": str(column)})
    for item in datatype_comparison.get("changes") or []:
        if isinstance(item, dict):
            schema_rows.append({
                "Change": "DATA TYPE CHANGED",
                "Column": item.get("column") or item.get("column_name") or str(item),
                "Previous type": item.get("previous_type") or item.get("old_type"),
                "Current type": item.get("current_type") or item.get("new_type"),
            })
        else:
            schema_rows.append({"Change": "DATA TYPE CHANGED", "Column": str(item)})

    if schema_rows:
        st.markdown("#### Schema changes")
        st.dataframe(pd.DataFrame(schema_rows), width="stretch", hide_index=True)

    with st.expander("Detailed comparison metadata"):
        st.json(_plain(comparison))


def _display_workflow_result(state):
    if not isinstance(state, dict):
        st.error("The workflow returned an unexpected result.")
        st.code(str(state))
        return

    status = str(state.get("workflow_status", "UNKNOWN")).upper()
    status_map = {
        "COMPLETED": st.success,
        "WAITING_FOR_APPROVAL": st.warning,
        "FAILED": st.error,
        "IN_PROGRESS": st.info,
        "STARTED": st.info,
    }
    status_map.get(status, st.info)(f"Workflow status: {status}")

    profile = state.get("profile_result") or {}
    metrics = st.columns(4)
    metrics[0].metric("Dataset", state.get("dataset_name") or state.get("source_name") or "—")
    metrics[1].metric("Rows", f"{state.get('total_rows', profile.get('total_rows', 0)):,}")
    metrics[2].metric("Columns", f"{state.get('total_columns', profile.get('total_columns', 0)):,}")
    metrics[3].metric("Current agent", state.get("current_agent") or "—")

    stages = [
        ("Ingestion", state.get("ingestion_status")),
        ("Dataset identification", state.get("dataset_identification_status")),
        ("Schema mapping", state.get("mapping_approval_status") or (state.get("mapping_result") or {}).get("status")),
        ("Business key", state.get("business_key_status")),
        ("Snapshot comparison", state.get("comparison_status")),
        ("Impact analysis", state.get("impact_status")),
        ("Final report", state.get("report_status")),
        ("Issue tracking", state.get("issue_insertion_status")),
    ]
    with st.expander("Workflow stage status", expanded=True):
        stage_df = pd.DataFrame([
            {"Stage": name, "Status": str(value or "NOT STARTED")} for name, value in stages
        ])
        st.dataframe(stage_df, width="stretch", hide_index=True)

    tabs = st.tabs(["Dataset & schema", "Business key", "Data Changes", "Snapshots & impact", "Final report", "Issues", "Row State"])

    with tabs[0]:
        st.markdown("#### Dataset identification")
        st.json(_plain({
            "dataset_id": state.get("dataset_id"),
            "dataset_name": state.get("dataset_name"),
            "dataset_identification_status": state.get("dataset_identification_status"),
            "dataset_candidates": state.get("dataset_candidates", []),
            "is_new_dataset": state.get("is_new_dataset"),
        }))
        st.markdown("#### Ingested schema")
        schema_data = state.get("standardized_schema") or state.get("incoming_schema") or []
        if schema_data:
            schema_df = pd.DataFrame(_plain(schema_data))

            # Databricks schema profiles can contain mixed-type sample_values
            # (for example numeric values and IDs such as "CA-2016-152156").
            # Convert nested/mixed samples to display-safe strings so Streamlit
            # can serialize the dataframe through Arrow without type conflicts.
            if "sample_values" in schema_df.columns:
                def _format_sample_values(value):
                    if value is None:
                        return ""
                    if isinstance(value, (list, tuple, set)):
                        return ", ".join(str(item) for item in value)
                    if isinstance(value, dict):
                        return json.dumps(value, ensure_ascii=False, default=str)
                    return str(value)

                schema_df["sample_values"] = schema_df["sample_values"].map(_format_sample_values).astype("string")

            # Make any remaining nested object cells safe for Streamlit/Arrow.
            for column in schema_df.columns:
                if schema_df[column].dtype == "object":
                    has_nested = schema_df[column].map(
                        lambda value: isinstance(value, (list, tuple, set, dict))
                    ).any()
                    if has_nested:
                        schema_df[column] = schema_df[column].map(
                            lambda value: json.dumps(value, ensure_ascii=False, default=str)
                            if isinstance(value, (list, tuple, set, dict)) else value
                        ).astype("string")

            st.dataframe(schema_df, width="stretch", hide_index=True)
        else:
            st.info("Schema details have not been returned yet.")
        if state.get("mapping_result"):
            with st.expander("Schema mapping details"):
                st.json(_plain(state["mapping_result"]))

    with tabs[1]:
        st.markdown("#### Business-key discovery and validation")
        st.write("**Discovered candidates**")
        st.json(_plain(state.get("business_key_candidate_combinations") or state.get("business_key_candidates") or []))
        st.write("**Validation results**")
        st.json(_plain(state.get("business_key_validation_results") or state.get("business_key_candidate_validation_results") or {}))
        st.write("**Recommended / approved key**")
        st.json(_plain({
            "recommendation": state.get("business_key_recommendation"),
            "approved_business_key": state.get("approved_business_key"),
            "business_key_status": state.get("business_key_status"),
        }))

    with tabs[2]:
        _display_git_style_comparison(state)

    with tabs[3]:
        st.markdown("#### Snapshot information")
        st.json(_plain({
            "current_snapshot_id": state.get("current_snapshot_id"),
            "previous_approved_snapshot_id": state.get("previous_approved_snapshot_id"),
            "snapshot_status": state.get("snapshot_status"),
            "snapshot_metadata": state.get("snapshot_metadata"),
            "comparison_status": state.get("comparison_status"),
            "comparison_results": state.get("comparison_results"),
        }))
        st.markdown("#### Impact analysis")
        st.json(_plain({
            "impact_status": state.get("impact_status"),
            "impact_results": state.get("impact_results"),
            "affected_reports": state.get("affected_reports"),
        }))

    with tabs[4]:
        report = state.get("report_result") or {}
        report_text = (
            report.get("markdown_report") or report.get("report_markdown")
            or report.get("content") or report.get("report")
        ) if isinstance(report, dict) else str(report)
        if report_text:
            st.markdown(report_text)
            st.download_button(
                "Download final quality report",
                data=str(report_text).encode("utf-8"),
                file_name="nexus_data_quality_report.md",
                mime="text/markdown",
                key="nexus_workflow_report_download",
            )
        else:
            st.info("The workflow has not produced a final report yet.")
        if isinstance(report, dict):
            with st.expander("Report metadata"):
                st.json(_plain(report))

    with tabs[5]:
        st.markdown("#### Issue records")
        issues = state.get("issue_records") or []
        if issues:
            st.dataframe(pd.DataFrame(_plain(issues)), width="stretch", hide_index=True)
        else:
            st.info("No issue records are currently available.")
        if state.get("issue_insertion_result"):
            st.json(_plain(state["issue_insertion_result"]))
        errors = state.get("errors") or []
        if errors:
            st.error("Workflow errors")
            for error in errors:
                st.write(f"- {error}")

    with tabs[6]:
        st.markdown("#### Complete workflow state")
        st.json(_plain(state))



def _display_schema_mapping_review(state, request, analyst):
    """Collect explicit analyst decisions in the format schema_mapping_agent expects."""
    review_items = (
        request.get("mapping_review_items")
        or request.get("review_items")
        or state.get("mapping_review_items")
        or []
    )
    if isinstance(review_items, dict):
        review_items = list(review_items.values())

    if not review_items:
        st.warning(
            "Schema mapping approval is pending, but no mapping review items were returned. "
            "The workflow state is shown below for diagnosis."
        )
        with st.expander("Mapping state details", expanded=True):
            st.json(_plain({
                "mapping_result": state.get("mapping_result"),
                "mapping_review_items": state.get("mapping_review_items"),
                "approval_request": request,
            }))
        return False, []

    # The Schema Mapping Agent validates decisions against its approved baseline.
    target_schema = (
        request.get("target_columns")
        or request.get("registered_columns")
        or state.get("baseline_schema")
        or state.get("previous_approved_schema")
        or state.get("approved_schema")
        or []
    )
    target_names = []
    for column in target_schema:
        if isinstance(column, dict):
            name = (
                column.get("column_name")
                or column.get("name")
                or column.get("column")
            )
        else:
            name = column
        if name is not None and str(name) not in target_names:
            target_names.append(str(name))

    # Keep decisions isolated by dataset and source table in Streamlit session state.
    decision_scope = (
        str(state.get("dataset_id") or "unknown_dataset")
        + "::"
        + str(state.get("table_name") or state.get("source_name") or "unknown_source")
    )
    decision_store = st.session_state.setdefault("nexus_mapping_decisions_by_scope", {})
    scoped_decisions = decision_store.setdefault(decision_scope, {})

    st.info(
        "Review each incoming column and select the matching column from the approved "
        "baseline. These choices are sent to the Schema Mapping Agent; the UI does not "
        "rename or modify your data."
    )

    # Include the agent's suggested target even if it was not included in a candidate list.
    all_resolved = True
    decisions_for_agent = []

    for index, item in enumerate(review_items):
        if not isinstance(item, dict):
            item = {"incoming_column": str(item)}

        incoming = (
            item.get("incoming_column")
            or item.get("source_column")
            or item.get("column_name")
            or item.get("column")
            or item.get("incoming")
            or f"Incoming column {index + 1}"
        )
        incoming = str(incoming)

        candidates = (
            item.get("candidate_mappings")
            or item.get("candidates")
            or item.get("possible_matches")
            or item.get("suggested_columns")
            or item.get("target_candidates")
            or item.get("matches")
            or []
        )
        candidate_names = []
        for candidate in candidates:
            if isinstance(candidate, dict):
                name = (
                    candidate.get("target_column")
                    or candidate.get("target")
                    or candidate.get("column_name")
                    or candidate.get("name")
                    or candidate.get("column")
                )
            else:
                name = candidate
            if name is not None and str(name) not in candidate_names:
                candidate_names.append(str(name))

        # The review payload currently provides suggested_previous_column rather
        # than a candidate array. Fall back to the complete approved baseline.
        suggested = item.get("suggested_previous_column") or item.get("previous_column")
        if not candidate_names:
            candidate_names = list(target_names)
        if suggested is not None and str(suggested) not in candidate_names:
            candidate_names.insert(0, str(suggested))

        if not candidate_names:
            st.error(
                f"No approved-baseline target columns were found for `{incoming}`. "
                "The mapping cannot be approved safely."
            )
            all_resolved = False
            continue

        options = ["-- Select approved target --"] + candidate_names
        previous = scoped_decisions.get(incoming)
        previous_target = (
            previous.get("previous_column")
            if isinstance(previous, dict)
            else None
        )
        if previous_target not in options:
            previous_target = str(suggested) if suggested is not None and str(suggested) in options else "-- Select approved target --"
        default_index = options.index(previous_target)

        with st.container(border=True):
            st.markdown(f"**Incoming column:** `{incoming}`")
            if suggested:
                st.caption(f"Agent suggestion: `{suggested}`")
            details = []
            if item.get("confidence") is not None:
                details.append(f"Confidence: {item.get('confidence')}")
            if item.get("name_similarity") is not None:
                details.append(f"Name similarity: {item.get('name_similarity')}")
            if item.get("type_compatibility") is not None:
                details.append(f"Type compatibility: {item.get('type_compatibility')}")
            if details:
                st.caption(" · ".join(details))
            selected_target = st.selectbox(
                f"Map `{incoming}` to approved column",
                options,
                index=default_index,
                key=f"nexus_schema_mapping_{decision_scope}_{index}_{incoming}",
            )

        if selected_target == "-- Select approved target --":
            all_resolved = False
            continue

        scoped_decisions[incoming] = {
            "incoming_column": incoming,
            "previous_column": selected_target,
        }
        decisions_for_agent.append({
            "incoming_column": incoming,
            "previous_column": selected_target,
            "decision": "APPROVED",
            "analyst": analyst.strip(),
            "confidence": item.get("confidence"),
        })

    decision_store[decision_scope] = scoped_decisions
    if not all_resolved:
        st.warning("Select an approved target for every ambiguous incoming column before continuing.")

    return all_resolved, decisions_for_agent


def display_data_quality_workflow(table_name):
    st.markdown('<div class="section-kicker">WORKSPACE / END-TO-END QUALITY</div>', unsafe_allow_html=True)
    st.markdown('<div class="section-title">NEXUS data quality workflow</div>', unsafe_allow_html=True)
    st.markdown('<div class="section-caption">Run ingestion, dataset identification, schema mapping, business-key checks, snapshot comparison, impact analysis and reporting.</div>', unsafe_allow_html=True)

    if table_name == SAMPLE_DATASET_LABEL:
        st.info("Select a Databricks table from the sidebar. The built-in sample dataset is for dashboard preview and is not registered in the workflow pipeline.")
        return

    st.caption(f"Workflow source: `{table_name}`")
    current = st.session_state.workflow_result
    if st.session_state.workflow_table != table_name:
        current = None

    c1, c2 = st.columns([2, 1])
    with c1:
        run_clicked = st.button("▶ Run complete data-quality workflow", type="primary", width="stretch", key="nexus_run_full_workflow")
    with c2:
        clear_clicked = st.button("Clear workflow", width="stretch", key="nexus_clear_workflow")

    if clear_clicked:
        st.session_state.workflow_result = None
        st.session_state.workflow_table = None
        st.rerun()

    if run_clicked:
        try:
            with st.spinner("NEXUS agents are processing the selected Databricks table..."):
                result = run_workflow(_workflow_initial_state(table_name))
            st.session_state.workflow_result = result
            st.session_state.workflow_table = table_name
            st.rerun()
        except Exception as error:
            st.error(f"Unable to run the workflow: {error}")
            return

    current = st.session_state.workflow_result if st.session_state.workflow_table == table_name else None
    if not isinstance(current, dict):
        st.info("Start the workflow to see each processing stage and its results here.")
        return

    approval_status = str(current.get("approval_status") or "").upper()
    workflow_status = str(current.get("workflow_status") or "").upper()
    if workflow_status == "WAITING_FOR_APPROVAL" or approval_status == "PENDING":
        st.warning(current.get("approval_message") or "Analyst approval is required before the workflow can continue.")
        approval_type = current.get("approval_type") or (current.get("approval_request") or {}).get("approval_type") or ""
        request = current.get("approval_request") or {}
        analyst = st.text_input("Analyst name", key="nexus_approval_analyst")
        approved_state = dict(current)
        approved_state["approval_status"] = "APPROVED"
        approved_state["approved_by"] = analyst.strip()

        mapping_review_complete = True
        mapping_decisions_for_agent = []
        if approval_type in {"SCHEMA_MAPPING", "COLUMN_MAPPING", "AMBIGUOUS_COLUMN_MAPPING"}:
            mapping_review_complete, mapping_decisions_for_agent = _display_schema_mapping_review(
                current,
                request,
                analyst,
            )
            # This exact list is consumed by schema_mapping_agent.py:
            # state.get("mapping_approval_decisions", []).
            approved_state["mapping_approval_decisions"] = mapping_decisions_for_agent
            approved_state["mapping_approval_required"] = False
            approved_state["mapping_approval_status"] = "APPROVED"
            approved_state["mapping_approved_by"] = analyst.strip()
            approved_state["mapping_approval_decision"] = {
                "approved": True,
                "approved_by": analyst.strip(),
                "decisions": mapping_decisions_for_agent,
            }
            approved_state["approval_request"] = {
                **request,
                "approval_type": approval_type,
                "mapping_decisions": mapping_decisions_for_agent,
            }

        elif approval_type == "BUSINESS_KEY":
            candidates = request.get("valid_candidates") or current.get("valid_business_key_candidates") or current.get("business_key_candidate_combinations") or []
            key_options = []
            for candidate in candidates:
                if isinstance(candidate, dict):
                    key = candidate.get("key_columns") or candidate.get("business_key") or candidate.get("columns") or candidate.get("approved_key")
                else:
                    key = candidate
                if isinstance(key, str):
                    key = [key]
                if isinstance(key, (list, tuple)) and key:
                    key_options.append(list(key))
            recommendation = (current.get("business_key_recommendation") or {}).get("recommended_key") or request.get("recommended_business_key") or request.get("recommended_key")
            if isinstance(recommendation, str):
                recommendation = [recommendation]
            if recommendation and recommendation not in key_options:
                key_options.insert(0, recommendation)
            if not key_options:
                key_options = [[x] for x in (request.get("candidate_columns") or current.get("business_key_columns") or [])]
            if key_options:
                selected_key = st.selectbox("Select business key", key_options, format_func=lambda x: " + ".join(x), key="nexus_approved_business_key")
                approved_state["approved_business_key"] = selected_key
                approved_state["business_key_columns"] = selected_key
                approved_state["business_key_approved"] = True
                approved_state["business_key_approval_decision"] = {"approved": True, "approved_key": selected_key, "status": "APPROVED"}
                approved_state["approval_request"] = {**request, "approved_key": selected_key, "selected_option": selected_key, "status": "APPROVED"}
            else:
                st.error("No validated business-key candidates are available to approve.")
        elif approval_type == "ISSUE_INSERTION":
            st.info("Approving this step authorizes insertion of the displayed issue records.")
            confirmed = st.checkbox("I approve inserting these issue records.", key="nexus_issue_insert_approval")
            approved_state["issue_insertion_approved"] = bool(confirmed)
        else:
            st.caption(f"Approval type: {approval_type or 'Not specified'}")
            if request:
                with st.expander("Review approval details", expanded=True):
                    st.json(_plain(request))

        if st.button(
            "Approve and resume workflow",
            type="primary",
            key="nexus_resume_workflow",
        ):
            if not analyst.strip():
                st.error("Enter the analyst name before approving.")

            elif not approval_type:
                st.error("Approval type is missing from workflow state.")

            elif approval_type == "ISSUE_INSERTION" and not approved_state.get("issue_insertion_approved"):
                st.error("Confirm issue insertion before continuing.")

            elif approval_type == "BUSINESS_KEY" and not approved_state.get("approved_business_key"):
                st.error("Select a validated business key before continuing.")

            elif approval_type in {"SCHEMA_MAPPING", "COLUMN_MAPPING", "AMBIGUOUS_COLUMN_MAPPING"} and not mapping_review_complete:
                st.error("Resolve every ambiguous column mapping before resuming the workflow.")

            else:
                try:
                    # Guard against an approval payload accidentally being resumed
                    # against a different active dataset or source table.
                    request_dataset_id = request.get("dataset_id")
                    active_dataset_id = current.get("dataset_id")
                    if request_dataset_id and active_dataset_id and str(request_dataset_id) != str(active_dataset_id):
                        raise ValueError("This approval request belongs to a different dataset. Rerun the workflow for the selected table.")

                    request_source = request.get("source_table") or request.get("table_name") or request.get("source_name")
                    active_source = current.get("table_name") or current.get("source_name")
                    if request_source and active_source and str(request_source).lower() != str(active_source).lower():
                        raise ValueError("This approval request belongs to a different source table. Rerun the workflow for the selected table.")

                    with st.spinner("Resuming NEXUS workflow after approval..."):
                        # Persist the approval details in the state expected by the supervisor.
                        approved_state["approval_type"] = approval_type
                        approved_state["approval_status"] = "APPROVED"
                        approved_state["approval_required"] = False
                        approved_state["workflow_status"] = "IN_PROGRESS"
                        approved_state["approved_by"] = analyst.strip()

                        if approval_type in {
                            "SNAPSHOT_APPROVAL",
                            "INITIAL_SCHEMA_APPROVAL",
                        }:
                            snapshot_id = (
                                approved_state.get("current_snapshot_id")
                                or approved_state.get("snapshot_id")
                            )
                            if not snapshot_id:
                                raise ValueError(
                                    "Current snapshot ID is missing; cannot approve the snapshot."
                                )

                            update_snapshot_approval(snapshot_id, "APPROVED")
                            approved_state["current_snapshot_status"] = "APPROVED"
                            approved_state["snapshot_status"] = "APPROVED"

                        approved_state["approval_request"] = {
                            **request,
                            "approval_type": approval_type,
                            "status": "APPROVED",
                            "approved_by": analyst.strip(),
                            **({"mapping_decisions": approved_state.get("mapping_approval_decisions", [])}
                               if approval_type in {"SCHEMA_MAPPING", "COLUMN_MAPPING", "AMBIGUOUS_COLUMN_MAPPING"}
                               else {}),
                        }

                        resumed = resume_workflow(approved_state)

                    if not isinstance(resumed, dict):
                        raise TypeError(
                            "resume_workflow() did not return a dictionary."
                        )

                    st.session_state.workflow_result = resumed
                    st.session_state.workflow_table = table_name
                    st.success("Workflow resumed successfully.")
                    st.rerun()

                except Exception as error:
                    st.error(f"Unable to resume workflow: {error}")
                    st.exception(error)

    _display_workflow_result(current)


# ============================================================
# 10. SIDEBAR
# ============================================================

with st.sidebar:

    st.markdown(
        """
        <div style="display:flex;align-items:center;gap:11px;padding:8px 0 18px;">
            <div style="background:linear-gradient(135deg,#083344,#172554);
                        border:1px solid #22d3ee;border-radius:11px;padding:9px;
                        font-size:24px;color:#22d3ee;">◈</div>
            <div>
                <div style="font-size:21px;font-weight:800;color:#f8fafc;">NEXUS AI</div>
                <div style="font-size:9px;letter-spacing:2px;color:#22d3ee;">ANALYTICS STUDIO</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.divider()

    st.markdown("### DATA EXPLORER")

    if not st.session_state.table_names:
        refresh_tables()

    if st.button("↻ Refresh table list", width="stretch"):
        refresh_tables()
        st.cache_data.clear()
        st.rerun()

    options = [
        SAMPLE_DATASET_LABEL
    ] + st.session_state.table_names

    if st.session_state.selected_dataset not in options:
        st.session_state.selected_dataset = SAMPLE_DATASET_LABEL

    selected_table = st.selectbox(
        "Select dataset",
        options=options,
        key="selected_dataset",
    )

    st.markdown("**Active dataset**")

    st.code(
        selected_table,
        language=None
    )

    if selected_table == SAMPLE_DATASET_LABEL:
        st.caption(
            "Local sample data · dashboard preview only"
        )

    else:
        st.caption(
            f"{len(st.session_state.table_names)} Databricks tables discovered"
        )

    st.divider()

    st.markdown("### WORKSPACE CONTROLS")

    if st.button(
        "↻ Refresh dashboard data",
        width="stretch"
    ):
        load_dashboard_data.clear()
        st.rerun()

    if st.button(
        "⌫ Clear AI conversation",
        width="stretch"
    ):
        st.session_state.chat_history = []
        st.session_state.langchain_messages = []
        st.rerun()

    st.divider()

    st.markdown("### SYSTEM STATUS")

    st.success("NEXUS interface active")

    st.caption(
        "SQL workspace runs directly through the SQL executor."
    )

    st.caption(
        "Natural-language requests use the LangGraph assistant."
    )


# ============================================================
# 11. MAIN HEADER
# ============================================================

st.markdown(
    """
    <div class="nexus-header">
        <div class="nexus-brand">
            <div class="nexus-logo">◈</div>
            <div>
                <div class="nexus-name">NEXUS AI</div>
                <div class="nexus-subtitle">INTELLIGENT ANALYTICS STUDIO</div>
                <div class="nexus-description">
                    DATA EXPLORATION · SQL ANALYSIS · VISUAL INTELLIGENCE
                </div>
            </div>
        </div>

        <div class="nexus-status">
            <div class="nexus-status-title">● WORKSPACE ACTIVE</div>
            <div class="nexus-status-subtitle">
                DATABRICKS CONNECTED VIA APP CONFIGURATION
            </div>
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)


# ============================================================
# 12. MAIN WORKSPACE TABS
# ============================================================

overview_tab, workflow_tab, sql_tab, ai_tab = st.tabs([
    "📊  ANALYTICS DASHBOARD",
    "🤖  DATA QUALITY WORKFLOW",
    "⌨️  SQL ANALYTICS STUDIO",
    "✦  NEXUS AI ASSISTANT",
])


# ------------------------------------------------------------
# ANALYTICS DASHBOARD
# ------------------------------------------------------------

with overview_tab:

    display_dashboard(selected_table)


# ------------------------------------------------------------
# COMPLETE DATA QUALITY WORKFLOW
# ------------------------------------------------------------

with workflow_tab:

    display_data_quality_workflow(selected_table)


# ------------------------------------------------------------
# SQL ANALYTICS STUDIO
# ------------------------------------------------------------

with sql_tab:

    st.markdown(
        '<div class="section-kicker">WORKSPACE / QUERY EDITOR</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<div class="section-title">SQL Analytics Studio</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<div class="section-caption">Write SQL, execute it directly on Databricks, inspect the result set and build charts.</div>',
        unsafe_allow_html=True,
    )

    if selected_table == SAMPLE_DATASET_LABEL:

        st.info(
            "Choose a Databricks table from the sidebar to run SQL queries."
        )

    else:

        st.markdown(
            f"**Current dataset:** `{selected_table}`"
        )

        default_query = (
            f"SELECT *\nFROM {get_dataset_table(selected_table)}\nLIMIT 100;"
            if not st.session_state.sql_editor_text
            else st.session_state.sql_editor_text
        )

        with st.form(
            "nexus_sql_editor_form",
            clear_on_submit=False
        ):

            sql_query = st.text_area(
                "SQL editor",
                value=default_query,
                height=260,
                key="sql_editor_input",
                help="Use read-only SQL statements supported by your SQL executor.",
                placeholder="SELECT * FROM workspace.default.your_table LIMIT 100;",
            )

            row_col, run_col, clear_col = st.columns([2, 2, 1])

            with row_col:

                sql_limit = st.selectbox(
                    "Maximum returned rows",
                    [100, 500, 1000, 5000],
                    index=1,
                )

            with run_col:

                st.markdown(
                    "<div style='height:27px'></div>",
                    unsafe_allow_html=True
                )

                run_sql = st.form_submit_button(
                    "▶ Run query",
                    width="stretch",
                    type="primary"
                )

            with clear_col:

                st.markdown(
                    "<div style='height:27px'></div>",
                    unsafe_allow_html=True
                )

                clear_sql = st.form_submit_button(
                    "Clear",
                    width="stretch"
                )

        if clear_sql:

            st.session_state.sql_editor_text = ""
            st.session_state.manual_sql_result = None
            st.rerun()

        if run_sql:

            st.session_state.sql_editor_text = sql_query

            if not sql_query.strip():

                st.warning("Enter a SQL query first.")

            else:

                try:

                    with st.spinner(
                        "Executing query on Databricks..."
                    ):

                        st.session_state.manual_sql_result = execute_sql_query(
                            sql_query.strip(),
                            confirmed=False,
                            limit=sql_limit,
                        )

                except Exception as error:

                    st.session_state.manual_sql_result = {
                        "status": "ERROR",
                        "error": str(error),
                        "query": sql_query.strip(),
                    }

        if st.session_state.manual_sql_result is not None:

            st.divider()

            st.markdown("### Query results")

            display_sql_results(
                st.session_state.manual_sql_result,
                key_prefix="manual_sql",
            )


# ------------------------------------------------------------
# NEXUS AI ASSISTANT
# ------------------------------------------------------------

with ai_tab:

    st.markdown(
        '<div class="section-kicker">WORKSPACE / AI COPILOT</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<div class="section-title">Ask NEXUS AI</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<div class="section-caption">Ask questions about data quality, table comparisons, snapshots, records and SQL analysis.</div>',
        unsafe_allow_html=True,
    )

    if selected_table == SAMPLE_DATASET_LABEL:

        st.info(
            "Select a Databricks table in the sidebar to activate the AI assistant."
        )

    else:

        left_chat, right_context = st.columns(
            [2.2, 1],
            gap="large"
        )

        with right_context:

            with st.container(border=True):

                st.markdown("#### Active context")

                st.markdown("**Selected table**")

                st.code(
                    selected_table,
                    language=None
                )

                st.markdown("**Capabilities**")

                st.caption("• Data quality checks")
                st.caption("• Snapshot history and comparison")
                st.caption("• Table-to-table comparison")
                st.caption("• Filtering and aggregation")
                st.caption("• SQL query analysis")
                st.caption("• Record inspection")

        with left_chat:

            with st.container(height=570, border=True):

                if not st.session_state.chat_history:

                    st.markdown("### Welcome to NEXUS AI")

                    st.caption(
                        "Start by asking a question about the selected Databricks table."
                    )

                for index, message in enumerate(
                    st.session_state.chat_history
                ):

                    with st.chat_message(message["role"]):

                        st.markdown(message["content"])

                        if message.get("chart_data") is not None:

                            display_charts(
                                message["chart_data"],
                                key_prefix=f"history_chart_{index}",
                            )

                        for sql_index, sql_result in enumerate(
                            message.get("sql_results", [])
                        ):

                            display_sql_results(
                                sql_result,
                                key_prefix=f"history_sql_{index}_{sql_index}",
                            )

            user_input = st.chat_input(
                "Ask NEXUS AI about your data...",
                key="nexus_chat_input",
            )

        if user_input:

            st.session_state.chat_history.append({
                "role": "user",
                "content": user_input,
            })

            previous_messages = list(
                st.session_state.langchain_messages
            )

            try:

                conversation_messages = [
                    msg for msg in previous_messages
                    if not (
                        isinstance(msg, SystemMessage)
                        and str(msg.content).startswith(
                            "ACTIVE_DATASET_CONTEXT:"
                        )
                    )
                ]

                conversation_messages.append(
                    SystemMessage(
                        content=f"ACTIVE_DATASET_CONTEXT: {selected_table}"
                    )
                )

                conversation_messages.append(
                    HumanMessage(content=user_input)
                )

                with st.spinner(
                    "NEXUS AI is analyzing your request..."
                ):

                    response = graph.invoke({
                        "messages": conversation_messages
                    })

                messages = response.get("messages", [])

                assistant_response = ""

                for message in reversed(messages):

                    if (
                        isinstance(message, AIMessage)
                        and message.content
                    ):
                        assistant_response = message.content
                        break

                if not assistant_response:

                    assistant_response = (
                        "The agent completed the request but did not "
                        "return a text response."
                    )

                sql_results = []
                chart_data = None

                for tool_message in messages:

                    if getattr(tool_message, "type", "") != "tool":
                        continue

                    parsed = parse_tool_output(
                        tool_message.content
                    )

                    if (
                        getattr(tool_message, "name", "")
                        == "execute_sql_tool"
                        and isinstance(parsed, dict)
                    ):
                        sql_results.append(parsed)

                    if (
                        chart_data is None
                        and parsed is not None
                        and create_chart_specs(parsed)
                    ):
                        chart_data = parsed

                st.session_state.langchain_messages = messages

                st.session_state.chat_history.append({
                    "role": "assistant",
                    "content": assistant_response,
                    "chart_data": chart_data,
                    "sql_results": sql_results,
                })

                st.rerun()

            except Exception as error:

                st.session_state.langchain_messages = previous_messages

                error_message = (
                    "An error occurred while processing your request:\n\n"
                    f"`{error}`"
                )

                st.session_state.chat_history.append({
                    "role": "assistant",
                    "content": error_message,
                })

                st.rerun()


# ============================================================
# 13. FOOTER
# ============================================================

st.markdown(
    """
    <div style="text-align:center;padding:25px 0 8px;color:#64748b;
                font-size:10px;letter-spacing:2px;">
        ◈ NEXUS AI · ANALYTICS STUDIO · POWERED BY DATABRICKS
    </div>
    """,
    unsafe_allow_html=True,
)
