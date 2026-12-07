
# import streamlit as st
# import plotly.graph_objects as go
# import pandas as pd
# import json
# import ast
# import html
# from datetime import datetime

# from langchain_core.messages import HumanMessage, AIMessage, SystemMessage
# from agent.graph import graph
# from pipeline.sql_executor import execute_sql_query
# from pipeline.data_query import (
#     get_schema_tables,
#     get_dataset_info,
#     get_dataset_table,
#     execute_select,
#     quote_column,
# )

# # ============================================================
# # 1. PAGE CONFIGURATION
# # ============================================================

# st.set_page_config(
#     page_title="NEXUS AI | Analytics Studio",
#     page_icon="◈",
#     layout="wide",
#     initial_sidebar_state="expanded",
# )

# SAMPLE_DATASET_LABEL = "Sample Tickets (Built-in)"

# # ============================================================
# # 2. THEME
# # ============================================================

# st.markdown(
#     """
#     <style>

#     /* MAIN APPLICATION */
#     .stApp {
#         background:
#             radial-gradient(circle at 12% 5%, #10243b 0%, transparent 32%),
#             radial-gradient(circle at 90% 12%, #082f49 0%, transparent 28%),
#             #080d18;
#         color: #e2e8f0;
#     }

#     [data-testid="stMainBlockContainer"] {
#         max-width: 1800px;
#         padding-top: 1.35rem;
#         padding-bottom: 2rem;
#     }

#     /* SIDEBAR */
#     [data-testid="stSidebar"] {
#         background: linear-gradient(180deg, #071426, #020617);
#         border-right: 1px solid rgba(34,211,238,.22);
#     }

#     [data-testid="stSidebar"] * {
#         color: #e2e8f0;
#     }

#     [data-testid="stSidebar"] [data-testid="stWidgetLabel"] p,
#     [data-testid="stSidebar"] label,
#     [data-testid="stSidebar"] h3 {
#         color: #F8FAFC !important;
#         font-weight: 700 !important;
#     }

#     /* SIDEBAR DATASET SELECTBOX */
#     [data-testid="stSidebar"] [data-baseweb="select"] > div {
#         background: #102B46 !important;
#         border: 1px solid #22D3EE !important;
#         border-radius: 9px !important;
#     }

#     [data-testid="stSidebar"] [data-baseweb="select"] *,
#     [data-testid="stSidebar"] [data-baseweb="select"] input {
#         color: #FFFFFF !important;
#         -webkit-text-fill-color: #FFFFFF !important;
#     }

#     [data-testid="stSidebar"] [data-baseweb="select"] svg {
#         fill: #FFFFFF !important;
#     }

#     /* ACTIVE DATASET CODE BOX */
#     [data-testid="stSidebar"] [data-testid="stCode"],
#     [data-testid="stSidebar"] [data-testid="stCode"] pre {
#         background: #102B46 !important;
#         border: 1px solid #22D3EE !important;
#         border-radius: 9px !important;
#     }

#     [data-testid="stSidebar"] [data-testid="stCode"] code {
#         color: #FFFFFF !important;
#         -webkit-text-fill-color: #FFFFFF !important;
#         font-weight: 700 !important;
#         overflow-wrap: anywhere !important;
#         white-space: pre-wrap !important;
#     }

#     /* SIDEBAR SYSTEM STATUS */
#     [data-testid="stSidebar"] [data-testid="stAlert"],
#     [data-testid="stSidebar"] [data-testid="stAlert"] > div {
#         background: #102B46 !important;
#         border: 1px solid #22D3EE !important;
#         border-radius: 9px !important;
#     }

#     [data-testid="stSidebar"] [data-testid="stAlert"] *,
#     [data-testid="stSidebar"] [data-testid="stAlert"] p {
#         color: #FFFFFF !important;
#         -webkit-text-fill-color: #FFFFFF !important;
#         font-weight: 600 !important;
#     }

#     [data-testid="stSidebar"] [data-testid="stMarkdownContainer"] strong {
#         color: #67E8F9 !important;
#     }

#     /* HEADINGS */
#     h1, h2, h3, h4 {
#         color: #f8fafc !important;
#     }

#     p, label, .stCaption {
#         color: #cbd5e1;
#     }

#     /* HEADER */
#     .nexus-header {
#         display:flex;
#         justify-content:space-between;
#         align-items:center;
#         gap:18px;
#         padding:22px 25px;
#         margin-bottom:18px;
#         background:linear-gradient(
#             110deg,
#             rgba(8,47,73,.9),
#             rgba(15,23,42,.96),
#             rgba(23,37,84,.85)
#         );
#         border:1px solid rgba(34,211,238,.38);
#         border-radius:16px;
#         box-shadow:0 0 24px rgba(8,145,178,.12);
#     }

#     .nexus-brand {
#         display:flex;
#         align-items:center;
#         gap:16px;
#     }

#     .nexus-logo {
#         display:flex;
#         align-items:center;
#         justify-content:center;
#         width:56px;
#         height:56px;
#         border-radius:14px;
#         background:linear-gradient(135deg,#083344,#172554);
#         border:1px solid #22d3ee;
#         color:#22d3ee;
#         font-size:30px;
#     }

#     .nexus-name {
#         font-size:28px;
#         font-weight:850;
#         letter-spacing:2px;
#         color:#f8fafc;
#     }

#     .nexus-subtitle {
#         margin-top:3px;
#         font-size:10px;
#         letter-spacing:2px;
#         color:#22d3ee;
#     }

#     .nexus-description {
#         margin-top:7px;
#         font-size:11px;
#         color:#cbd5e1;
#     }

#     .nexus-status {
#         text-align:right;
#         padding:10px 14px;
#         border-radius:10px;
#         background:rgba(6,78,59,.3);
#         border:1px solid rgba(52,211,153,.35);
#     }

#     .nexus-status-title {
#         color:#34d399;
#         font-size:11px;
#         font-weight:700;
#     }

#     .nexus-status-subtitle {
#         color:#cbd5e1;
#         font-size:10px;
#         margin-top:4px;
#     }

#     /* SECTION HEADINGS */
#     .section-kicker {
#         color:#22d3ee;
#         font-size:10px;
#         font-weight:700;
#         letter-spacing:2px;
#         margin-bottom:4px;
#     }

#     .section-title {
#         color:#f8fafc;
#         font-size:22px;
#         font-weight:750;
#     }

#     .section-caption {
#         color:#94a3b8;
#         font-size:12px;
#         margin-bottom:14px;
#     }

#     /* TABS */
#     .stTabs [data-baseweb="tab-list"] {
#         gap:9px;
#         border-bottom:1px solid rgba(34,211,238,.2);
#     }

#     .stTabs [data-baseweb="tab"] {
#         background:#111c2e;
#         border:1px solid rgba(148,163,184,.15);
#         border-radius:9px 9px 0 0;
#         padding:11px 18px;
#         color:#cbd5e1;
#     }

#     .stTabs [aria-selected="true"] {
#         background:#0c3044 !important;
#         border-bottom:2px solid #22d3ee !important;
#         color:#22d3ee !important;
#     }

#     /* METRICS */
#     [data-testid="stMetric"] {
#         background:rgba(15,23,42,.85);
#         border:1px solid rgba(34,211,238,.22);
#         border-radius:12px;
#         padding:14px;
#     }

#     [data-testid="stMetricLabel"] {
#         color:#cbd5e1;
#     }

#     [data-testid="stMetricValue"] {
#         color:#f8fafc;
#     }

#     [data-testid="stVerticalBlockBorderWrapper"] {
#         border-color:rgba(34,211,238,.2) !important;
#         border-radius:12px !important;
#     }

#     /* =====================================================
#        ALL INPUT BOXES - BLUE BACKGROUND, WHITE TEXT
#     ===================================================== */

#     .stTextInput input,
#     .stTextArea textarea,
#     .stNumberInput input,
#     [data-testid="stChatInput"] textarea,
#     [data-testid="stDateInput"] input,
#     [data-testid="stTimeInput"] input {
#         background-color:#102B46 !important;
#         color:#FFFFFF !important;
#         -webkit-text-fill-color:#FFFFFF !important;
#         caret-color:#22D3EE !important;
#         border:1px solid #22D3EE !important;
#         border-radius:9px !important;
#     }

#     /* SQL EDITOR */
#     .stTextArea textarea {
#         background:#102B46 !important;
#         color:#FFFFFF !important;
#         -webkit-text-fill-color:#FFFFFF !important;
#         font-family:Consolas,monospace !important;
#         font-size:13px !important;
#     }

#     /* PLACEHOLDERS */
#     .stTextInput input::placeholder,
#     .stTextArea textarea::placeholder,
#     [data-testid="stChatInput"] textarea::placeholder {
#         color:#CBD5E1 !important;
#         -webkit-text-fill-color:#CBD5E1 !important;
#         opacity:1 !important;
#     }

#     /* CHAT INPUT */
#     [data-testid="stChatInput"] {
#         background:#102B46 !important;
#         border:1px solid #22D3EE !important;
#         border-radius:10px !important;
#     }

#     [data-testid="stChatInput"] textarea {
#         background:#102B46 !important;
#         color:#FFFFFF !important;
#         -webkit-text-fill-color:#FFFFFF !important;
#     }

#     /* MAIN DROPDOWNS */
#     [data-baseweb="select"] > div {
#         background:#102B46 !important;
#         border:1px solid #22D3EE !important;
#         border-radius:9px !important;
#     }

#     [data-baseweb="select"] input,
#     [data-baseweb="select"] [role="combobox"],
#     [data-baseweb="select"] [role="combobox"] * {
#         color:#FFFFFF !important;
#         -webkit-text-fill-color:#FFFFFF !important;
#     }

#     [data-baseweb="select"] svg {
#         fill:#FFFFFF !important;
#     }

#     /* DROPDOWN MENU */
#     [data-baseweb="popover"],
#     [data-baseweb="menu"],
#     [data-baseweb="popover"] > div {
#         background:#102B46 !important;
#     }

#     [data-baseweb="popover"] [role="option"],
#     [data-baseweb="menu"] [role="option"] {
#         background:#102B46 !important;
#         color:#FFFFFF !important;
#     }

#     [data-baseweb="popover"] [role="option"]:hover,
#     [data-baseweb="menu"] [role="option"]:hover {
#         background:#164E63 !important;
#         color:#FFFFFF !important;
#     }

#     /* =====================================================
#        IMPORTANT: STREAMLIT INFO / WARNING / SUCCESS BOXES
#        Fixes the pale yellow, pale blue and pale green boxes.
#     ===================================================== */

#     [data-testid="stAlert"],
#     [data-testid="stAlert"] > div {
#         background:#102B46 !important;
#         border:1px solid #22D3EE !important;
#         border-radius:10px !important;
#     }

#     [data-testid="stAlert"] *,
#     [data-testid="stAlert"] p,
#     [data-testid="stAlert"] span,
#     [data-testid="stAlert"] div {
#         color:#FFFFFF !important;
#         -webkit-text-fill-color:#FFFFFF !important;
#     }

#     /* ALERT ICONS */
#     [data-testid="stAlert"] svg {
#         fill:#67E8F9 !important;
#         color:#67E8F9 !important;
#     }

#     /* CODE BOXES - ACTIVE DATASET AND SQL */
#     [data-testid="stCode"],
#     [data-testid="stCode"] pre,
#     [data-testid="stCode"] code {
#         background:#102B46 !important;
#         color:#FFFFFF !important;
#         -webkit-text-fill-color:#FFFFFF !important;
#         border-radius:9px !important;
#     }

#     /* INPUT FOCUS */
#     .stTextInput input:focus,
#     .stTextArea textarea:focus,
#     [data-testid="stChatInput"] textarea:focus {
#         border:1px solid #67E8F9 !important;
#         box-shadow:0 0 10px rgba(34,211,238,.35) !important;
#     }

#     /* BUTTONS */
#     .stButton > button,
#     .stDownloadButton > button {
#         background:linear-gradient(135deg,#0891b2,#2563eb);
#         color:white;
#         border:1px solid #22d3ee;
#         border-radius:9px;
#         font-weight:650;
#     }

#     .stButton > button:hover,
#     .stDownloadButton > button:hover {
#         border-color:#67e8f9;
#         box-shadow:0 0 14px rgba(34,211,238,.25);
#     }

#     /* CHAT MESSAGES */
#     [data-testid="stChatMessage"] {
#         background:rgba(15,23,42,.82);
#         border:1px solid rgba(34,211,238,.2);
#         border-radius:12px;
#         padding:12px;
#         margin-bottom:9px;
#     }

#     hr {
#         border-color:rgba(34,211,238,.22);
#     }

#     footer, #MainMenu {
#         visibility:hidden;
#     }

#     @media(max-width:700px) {
#         .nexus-header {
#             flex-direction:column;
#             align-items:flex-start;
#         }

#         .nexus-status {
#             text-align:left;
#             width:100%;
#         }
#     }

#     </style>
#     """,
#     unsafe_allow_html=True,
# )


# # ============================================================
# # 3. SAMPLE DATA
# # ============================================================

# @st.cache_data
# def get_sample_data():
#     rows = [
#         [1001, "Unable to login", "High", "Technical Support", "Open", "English", "2026-11-01", 0, 2],
#         [1002, "Payment failed", "High", "Billing and Payments", "Closed", "English", "2026-11-02", 45, 4],
#         [1003, "Product information", "Low", "Sales and Pre-Sales", "Open", "English", "2026-11-03", 0, 3],
#         [1004, "Account locked", "Critical", "Technical Support", "Pending", "French", "2026-11-04", 120, None],
#         [1005, "Refund request", "Medium", "Billing and Payments", "Closed", "English", "2026-11-05", 60, 5],
#         [1006, "Application error", "High", "Technical Support", "Open", "Spanish", "2026-11-06", 0, 2],
#         [1007, "Invoice correction", "Low", "Billing and Payments", "Closed", "English", "2026-11-07", 30, 4],
#         [1008, "Subscription issue", "Medium", "Sales and Pre-Sales", "Pending", "German", "2026-11-08", 90, 3],
#         [1009, "Server unavailable", "Critical", "Technical Support", "Open", "English", "2026-11-09", 0, None],
#         [1010, "Wrong transaction", "High", "Billing and Payments", "Closed", "French", "2026-11-10", 75, 1],
#         [1011, "Product demo", "Low", "Sales and Pre-Sales", "Closed", "English", "2026-11-11", 25, 5],
#         [1012, "Password reset", "Medium", "Technical Support", "Pending", "Spanish", "2026-11-12", 50, 3],
#         [1013, "Duplicate charge", "High", "Billing and Payments", "Open", "English", "2026-11-13", 0, 2],
#         [1014, "Feature request", "Low", "Sales and Pre-Sales", "Closed", "German", "2026-11-14", 40, 4],
#         [1015, "Network issue", "Critical", "Technical Support", "Open", "English", "2026-11-15", 0, None],
#         [1016, "Billing clarification", "Medium", "Billing and Payments", "Closed", "French", "2026-11-16", 35, 4],
#     ]

#     columns = [
#         "ticket_id", "subject", "priority", "queue", "status",
#         "language", "created_date", "resolution_time", "satisfaction_score",
#     ]

#     df = pd.DataFrame(rows, columns=columns)
#     df = pd.concat([df, df.iloc[[0]]], ignore_index=True)

#     return df


# # ============================================================
# # 4. SESSION STATE
# # ============================================================

# defaults = {
#     "chat_history": [],
#     "langchain_messages": [],
#     "table_names": [],
#     "selected_dataset": SAMPLE_DATASET_LABEL,
#     "manual_sql_result": None,
#     "sql_editor_text": "",
# }

# for key, value in defaults.items():
#     if key not in st.session_state:
#         st.session_state[key] = value


# # ============================================================
# # 5. TABLE DISCOVERY
# # ============================================================

# def extract_table_names(result):
#     names = []

#     def walk(item):
#         if isinstance(item, str):
#             names.append(item)

#         elif isinstance(item, dict):
#             name = (
#                 item.get("table_name") or item.get("tableName")
#                 or item.get("name") or item.get("full_name")
#                 or item.get("fullName")
#             )

#             if name:
#                 names.append(str(name))

#             for key in ("tables", "data", "results", "items"):
#                 if key in item:
#                     walk(item[key])

#         elif isinstance(item, (list, tuple)):
#             for value in item:
#                 walk(value)

#     walk(result)

#     cleaned = []

#     for name in names:
#         name = name.strip()

#         if not name or name.endswith("___online_index_view"):
#             continue

#         if name.startswith("event_log_"):
#             continue

#         if name not in cleaned:
#             cleaned.append(name)

#     return cleaned


# def refresh_tables():
#     try:
#         st.session_state.table_names = extract_table_names(
#             get_schema_tables()
#         )

#     except Exception as error:
#         st.session_state.table_names = []
#         st.error(f"Unable to load Databricks tables: {error}")


# # ============================================================
# # 6. DASHBOARD DATA LOADER
# # ============================================================

# @st.cache_data(ttl=30, show_spinner=False)
# def load_dashboard_data(table_name):

#     if table_name == SAMPLE_DATASET_LABEL:
#         df = get_sample_data()

#         schema = [
#             {"column_name": col, "data_type": str(df[col].dtype)}
#             for col in df.columns
#         ]

#         null_counts = {
#             col: int(count)
#             for col, count in df.isnull().sum().items()
#         }

#         chart_col = "priority"

#         chart_df = (
#             df[chart_col].fillna("(NULL)").astype(str)
#             .value_counts().head(10).rename_axis("category")
#             .reset_index(name="record_count")
#         )

#         return {
#             "table_name": table_name,
#             "total_rows": len(df),
#             "total_columns": len(df.columns),
#             "schema": schema,
#             "preview": df.to_dict("records"),
#             "null_counts": null_counts,
#             "total_nulls": int(df.isnull().sum().sum()),
#             "duplicate_count": int(df.duplicated().sum()),
#             "duplicate_error": None,
#             "chart_column": chart_col,
#             "chart_data": chart_df.to_dict("records"),
#             "last_updated": datetime.now().strftime(
#                 "%d %b %Y, %I:%M:%S %p"
#             ),
#             "source": "sample",
#         }

#     info = get_dataset_info(table_name)
#     schema = info["columns"]

#     full_table = get_dataset_table(table_name)
#     total_rows = info["total_records"]

#     preview = execute_select(
#         f"SELECT * FROM {full_table} LIMIT 100"
#     )

#     null_counts = {}
#     total_nulls = 0

#     if schema:
#         expressions = []

#         for index, column in enumerate(schema):
#             expressions.append(
#                 f"SUM(CASE WHEN {quote_column(column['column_name'])} IS NULL "
#                 f"THEN 1 ELSE 0 END) AS null_{index}"
#             )

#         null_result = execute_select(
#             f"SELECT {', '.join(expressions)} FROM {full_table}"
#         )

#         if null_result:
#             for index, column in enumerate(schema):
#                 count = int(
#                     null_result[0].get(f"null_{index}") or 0
#                 )

#                 null_counts[column["column_name"]] = count
#                 total_nulls += count

#     duplicate_count = None
#     duplicate_error = None

#     if schema:
#         try:
#             group_columns = ", ".join(
#                 quote_column(column["column_name"])
#                 for column in schema
#             )

#             duplicate_query = f"""
#                 SELECT COALESCE(SUM(duplicate_rows), 0) AS duplicate_count
#                 FROM (
#                     SELECT COUNT(*) - 1 AS duplicate_rows
#                     FROM {full_table}
#                     GROUP BY {group_columns}
#                     HAVING COUNT(*) > 1
#                 ) duplicate_records
#             """

#             duplicate_result = execute_select(duplicate_query)

#             if duplicate_result:
#                 duplicate_count = int(
#                     duplicate_result[0]["duplicate_count"] or 0
#                 )

#         except Exception as error:
#             duplicate_error = str(error)

#     chart_column = None

#     for column in schema:
#         dtype = column["data_type"].lower()

#         if any(
#             token in dtype
#             for token in ("string", "boolean", "date", "timestamp")
#         ):
#             chart_column = column["column_name"]
#             break

#     if chart_column is None:
#         for column in schema:
#             dtype = column["data_type"].lower()

#             if any(
#                 token in dtype
#                 for token in (
#                     "int", "bigint", "double", "float",
#                     "decimal", "smallint"
#                 )
#             ):
#                 chart_column = column["column_name"]
#                 break

#     chart_data = []

#     if chart_column:
#         chart_query = f"""
#             SELECT
#                 COALESCE(
#                     CAST({quote_column(chart_column)} AS STRING),
#                     '(NULL)'
#                 ) AS category,
#                 COUNT(*) AS record_count
#             FROM {full_table}
#             GROUP BY {quote_column(chart_column)}
#             ORDER BY record_count DESC
#             LIMIT 10
#         """

#         chart_data = execute_select(chart_query)

#     return {
#         "table_name": table_name,
#         "total_rows": total_rows,
#         "total_columns": len(schema),
#         "schema": schema,
#         "preview": preview,
#         "null_counts": null_counts,
#         "total_nulls": total_nulls,
#         "duplicate_count": duplicate_count,
#         "duplicate_error": duplicate_error,
#         "chart_column": chart_column,
#         "chart_data": chart_data,
#         "last_updated": datetime.now().strftime(
#             "%d %b %Y, %I:%M:%S %p"
#         ),
#         "source": "databricks",
#     }


# # ============================================================
# # 7. CHART HELPERS
# # ============================================================

# def style_figure(fig, height=380):

#     fig.update_layout(
#         paper_bgcolor="rgba(0,0,0,0)",
#         plot_bgcolor="rgba(15,23,42,.8)",
#         font=dict(color="#F1F5F9"),
#         height=height,
#         margin=dict(l=15, r=15, t=55, b=45),
#         xaxis=dict(
#             gridcolor="rgba(148,163,184,.12)",
#             color="#CBD5E1"
#         ),
#         yaxis=dict(
#             gridcolor="rgba(148,163,184,.12)",
#             color="#CBD5E1"
#         ),
#     )

#     return fig


# def display_dashboard(table_name):

#     st.markdown(
#         '<div class="section-kicker">WORKSPACE / OVERVIEW</div>',
#         unsafe_allow_html=True
#     )

#     st.markdown(
#         '<div class="section-title">Dataset overview</div>',
#         unsafe_allow_html=True
#     )

#     st.markdown(
#         '<div class="section-caption">Monitor table volume, structure, completeness and distribution.</div>',
#         unsafe_allow_html=True,
#     )

#     try:
#         with st.spinner("Loading selected dataset..."):
#             data = load_dashboard_data(table_name)

#         status_col, time_col = st.columns([2, 3])

#         with status_col:
#             if data["source"] == "sample":
#                 st.warning("SAMPLE DATA · LOCAL PREVIEW")
#             else:
#                 st.success("LIVE DATA · DATABRICKS")

#         with time_col:
#             st.caption(f"Last refreshed: {data['last_updated']}")

#         if data["source"] == "sample":
#             st.info(
#                 "This built-in sample dataset is stored locally "
#                 "and is not uploaded to Databricks."
#             )

#         k1, k2, k3, k4 = st.columns(4)

#         k1.metric("Total records", f"{data['total_rows']:,}")
#         k2.metric("Columns", f"{data['total_columns']:,}")
#         k3.metric("Null values", f"{data['total_nulls']:,}")

#         k4.metric(
#             "Duplicate rows",
#             f"{data['duplicate_count']:,}"
#             if data["duplicate_count"] is not None
#             else "Unavailable",
#         )

#         tab_overview, tab_preview, tab_schema, tab_quality = st.tabs(
#             ["Distribution", "Data preview", "Schema", "Data quality"]
#         )

#         with tab_overview:

#             left, right = st.columns(2)

#             chart_records = data.get("chart_data") or []

#             if chart_records:
#                 chart_df = pd.DataFrame(chart_records)

#                 labels = chart_df["category"].astype(str).tolist()
#                 values = chart_df["record_count"].tolist()

#                 with left:
#                     fig = go.Figure(
#                         go.Bar(
#                             x=labels,
#                             y=values,
#                             marker_color="#0891B2",
#                             text=values,
#                             textposition="auto",
#                         )
#                     )

#                     fig.update_layout(
#                         title=f"Records by {data['chart_column']}",
#                         yaxis_title="Records"
#                     )

#                     st.plotly_chart(
#                         style_figure(fig),
#                         use_container_width=True,
#                         key=f"overview_bar_{table_name}"
#                     )

#                 with right:
#                     fig = go.Figure(
#                         go.Pie(
#                             labels=labels,
#                             values=values,
#                             hole=.48,
#                             textinfo="label+percent"
#                         )
#                     )

#                     fig.update_layout(
#                         title=f"Share by {data['chart_column']}"
#                     )

#                     st.plotly_chart(
#                         style_figure(fig),
#                         use_container_width=True,
#                         key=f"overview_pie_{table_name}"
#                     )

#             else:
#                 st.info(
#                     "No suitable category column was found "
#                     "for distribution charts."
#                 )

#             st.markdown("#### Null values by column")

#             nonzero = {
#                 k: v
#                 for k, v in data["null_counts"].items()
#                 if v > 0
#             }

#             if nonzero:
#                 fig = go.Figure(
#                     go.Bar(
#                         x=list(nonzero.keys()),
#                         y=list(nonzero.values()),
#                         marker_color="#F59E0B",
#                         text=list(nonzero.values()),
#                         textposition="auto",
#                     )
#                 )

#                 fig.update_layout(yaxis_title="Null count")

#                 st.plotly_chart(
#                     style_figure(fig, 330),
#                     use_container_width=True,
#                     key=f"nulls_{table_name}"
#                 )

#             else:
#                 st.success("No null values found.")

#         with tab_preview:

#             preview_df = pd.DataFrame(data.get("preview") or [])

#             if not preview_df.empty:
#                 st.dataframe(
#                     preview_df,
#                     use_container_width=True,
#                     hide_index=True,
#                     height=430
#                 )

#                 st.caption(f"Showing {len(preview_df)} records.")

#                 st.download_button(
#                     "Download preview CSV",
#                     preview_df.to_csv(index=False).encode("utf-8"),
#                     file_name="nexus_table_preview.csv",
#                     mime="text/csv",
#                     key=f"preview_download_{table_name}",
#                 )

#             else:
#                 st.info("No records returned for this table.")

#         with tab_schema:

#             schema_df = pd.DataFrame(data["schema"])

#             if not schema_df.empty:
#                 schema_df.columns = ["Column name", "Data type"]

#                 st.dataframe(
#                     schema_df,
#                     use_container_width=True,
#                     hide_index=True
#                 )

#             else:
#                 st.info("Schema information is unavailable.")

#         with tab_quality:

#             total_cells = data["total_rows"] * data["total_columns"]

#             completeness = (
#                 (total_cells - data["total_nulls"]) / total_cells * 100
#                 if total_cells else 100.0
#             )

#             q1, q2 = st.columns(2)

#             q1.metric("Data completeness", f"{completeness:.2f}%")
#             q2.metric("Missing values", f"{data['total_nulls']:,}")

#             st.progress(
#                 max(0.0, min(completeness / 100, 1.0))
#             )

#             null_df = pd.DataFrame(
#                 [
#                     {"Column": col, "Null count": count}
#                     for col, count in data["null_counts"].items()
#                 ]
#             )

#             if not null_df.empty:
#                 st.dataframe(
#                     null_df,
#                     use_container_width=True,
#                     hide_index=True
#                 )

#             if data["duplicate_count"] is not None:

#                 if data["duplicate_count"] == 0:
#                     st.success("No duplicate rows detected.")

#                 else:
#                     st.warning(
#                         f"{data['duplicate_count']:,} duplicate rows detected."
#                     )

#             elif data["duplicate_error"]:
#                 st.warning(
#                     "Duplicate calculation was unavailable for this table."
#                 )

#     except Exception as error:

#         st.error(f"Unable to load dashboard data: {error}")

#         st.info(
#             "Check your Databricks connection, table permissions, "
#             "and selected table."
#         )


# # ============================================================
# # 8. SQL RESULTS + VISUALIZATION
# # ============================================================

# def display_sql_results(result, key_prefix="sql_result"):

#     if not isinstance(result, dict):
#         st.error("The SQL executor returned an unexpected result.")
#         return

#     status = str(result.get("status", "")).upper()

#     if status == "SUCCESS":

#         records = result.get("records") or []
#         columns = result.get("columns") or []
#         returned = result.get("returned_rows", len(records))

#         a, b, c = st.columns(3)

#         a.metric("Rows returned", f"{returned:,}")
#         b.metric("Query type", result.get("query_type", "READ"))

#         elapsed = result.get("execution_time_seconds")

#         c.metric(
#             "Execution time",
#             f"{elapsed:.2f}s"
#             if isinstance(elapsed, (int, float))
#             else "—"
#         )

#         if result.get("query"):
#             with st.expander("View executed SQL"):
#                 st.code(result["query"], language="sql")

#         if records:

#             df = pd.DataFrame(records)

#             if columns:
#                 df = df.reindex(columns=columns)

#             st.dataframe(
#                 df,
#                 use_container_width=True,
#                 hide_index=True,
#                 height=380
#             )

#             st.download_button(
#                 "Download query results (CSV)",
#                 df.to_csv(index=False).encode("utf-8"),
#                 file_name="nexus_query_results.csv",
#                 mime="text/csv",
#                 key=f"{key_prefix}_download",
#             )

#             display_query_visualization(
#                 result,
#                 key_prefix=f"{key_prefix}_visual"
#             )

#         else:
#             st.info(
#                 "Query completed successfully but returned no rows."
#             )

#         if result.get("truncated"):
#             st.warning(
#                 "The returned results were limited. "
#                 "Add a WHERE clause or reduce the result size."
#             )

#     elif status == "CONFIRMATION_REQUIRED":

#         st.warning(
#             result.get(
#                 "message",
#                 "This operation requires confirmation."
#             )
#         )

#         if result.get("query"):
#             st.code(result["query"], language="sql")

#     else:

#         st.error(
#             result.get("error")
#             or result.get("message")
#             or "SQL execution failed."
#         )

#         if result.get("query"):
#             with st.expander("View submitted SQL"):
#                 st.code(result["query"], language="sql")


# def display_query_visualization(result, key_prefix="query_chart"):

#     records = result.get("records") or []

#     if not records:
#         return

#     df = pd.DataFrame(records)

#     if len(df.columns) == 0:
#         return

#     st.markdown("#### Visualization builder")

#     numeric_cols = df.select_dtypes(
#         include=["number"]
#     ).columns.tolist()

#     c1, c2, c3 = st.columns(3)

#     with c1:
#         chart_type = st.selectbox(
#             "Chart type",
#             ["Bar", "Line", "Pie", "Scatter"],
#             key=f"{key_prefix}_type",
#         )

#     with c2:
#         x_col = st.selectbox(
#             "Category / X axis",
#             df.columns.tolist(),
#             key=f"{key_prefix}_x"
#         )

#     with c3:
#         y_options = (
#             numeric_cols
#             if numeric_cols
#             else df.columns.tolist()
#         )

#         y_col = st.selectbox(
#             "Value / Y axis",
#             y_options,
#             key=f"{key_prefix}_y"
#         )

#     if chart_type == "Pie":

#         values = pd.to_numeric(
#             df[y_col],
#             errors="coerce"
#         ).fillna(0)

#         fig = go.Figure(
#             go.Pie(
#                 labels=df[x_col].astype(str),
#                 values=values,
#                 hole=.4
#             )
#         )

#     elif chart_type == "Scatter":

#         if x_col not in numeric_cols or y_col not in numeric_cols:
#             st.warning(
#                 "For a scatter plot, choose numeric columns for both axes."
#             )
#             return

#         fig = go.Figure(
#             go.Scatter(
#                 x=df[x_col],
#                 y=df[y_col],
#                 mode="markers",
#                 marker=dict(size=9, color="#22D3EE"),
#             )
#         )

#     elif y_col not in numeric_cols:

#         st.warning("Choose a numeric column for the Y axis.")
#         return

#     elif chart_type == "Line":

#         fig = go.Figure(
#             go.Scatter(
#                 x=df[x_col].astype(str),
#                 y=df[y_col],
#                 mode="lines+markers",
#                 line=dict(color="#22D3EE", width=3),
#             )
#         )

#     else:

#         fig = go.Figure(
#             go.Bar(
#                 x=df[x_col].astype(str),
#                 y=df[y_col],
#                 marker_color="#0891B2",
#             )
#         )

#     fig.update_layout(
#         title=f"{y_col} by {x_col}",
#         xaxis_title=x_col,
#         yaxis_title=y_col
#     )

#     st.plotly_chart(
#         style_figure(fig, 420),
#         use_container_width=True,
#         key=f"{key_prefix}_plot"
#     )


# # ============================================================
# # 9. AI TOOL OUTPUT HELPERS
# # ============================================================

# def parse_tool_output(content):

#     if isinstance(content, (dict, list)):
#         return content

#     if not isinstance(content, str):
#         return None

#     try:
#         return json.loads(content)

#     except Exception:
#         try:
#             return ast.literal_eval(content)

#         except Exception:
#             return None


# def find_dict_with_keys(data, required_keys):

#     if isinstance(data, dict):

#         if all(key in data for key in required_keys):
#             return data

#         for value in data.values():
#             found = find_dict_with_keys(value, required_keys)

#             if found is not None:
#                 return found

#     elif isinstance(data, list):

#         for item in data:
#             found = find_dict_with_keys(item, required_keys)

#             if found is not None:
#                 return found

#     return None


# def create_chart_specs(data):

#     charts = []

#     if not isinstance(data, (dict, list)):
#         return charts

#     null_data = find_dict_with_keys(
#         data,
#         ["null_values"]
#     )

#     if null_data and isinstance(null_data.get("null_values"), dict):

#         values = {
#             key: value
#             for key, value in null_data["null_values"].items()
#             if isinstance(value, (int, float))
#         }

#         if values:
#             charts.append({
#                 "title": "Null value distribution",
#                 "labels": list(values.keys()),
#                 "values": list(values.values()),
#             })

#     summary = find_dict_with_keys(
#         data,
#         [
#             "matched",
#             "count_mismatches",
#             "missing_in_gold",
#             "extra_in_gold"
#         ]
#     )

#     if summary:

#         charts.append({
#             "title": "Aggregation validation results",
#             "labels": [
#                 "Matched",
#                 "Count mismatches",
#                 "Missing in gold",
#                 "Extra in gold"
#             ],
#             "values": [
#                 summary.get("matched", 0),
#                 summary.get("count_mismatches", 0),
#                 summary.get("missing_in_gold", 0),
#                 summary.get("extra_in_gold", 0),
#             ],
#         })

#     return charts


# def display_charts(data, key_prefix="agent"):

#     charts = create_chart_specs(data)

#     for index, chart in enumerate(charts):

#         st.markdown(f"#### {chart['title']}")

#         fig = go.Figure(
#             go.Bar(
#                 x=chart["labels"],
#                 y=chart["values"],
#                 marker_color="#0891B2",
#                 text=chart["values"],
#                 textposition="auto",
#             )
#         )

#         st.plotly_chart(
#             style_figure(fig, 320),
#             use_container_width=True,
#             key=f"{key_prefix}_{index}",
#         )


# # ============================================================
# # 10. SIDEBAR
# # ============================================================

# with st.sidebar:

#     st.markdown(
#         """
#         <div style="display:flex;align-items:center;gap:11px;padding:8px 0 18px;">
#             <div style="background:linear-gradient(135deg,#083344,#172554);
#                         border:1px solid #22d3ee;border-radius:11px;padding:9px;
#                         font-size:24px;color:#22d3ee;">◈</div>
#             <div>
#                 <div style="font-size:21px;font-weight:800;color:#f8fafc;">NEXUS AI</div>
#                 <div style="font-size:9px;letter-spacing:2px;color:#22d3ee;">ANALYTICS STUDIO</div>
#             </div>
#         </div>
#         """,
#         unsafe_allow_html=True,
#     )

#     st.divider()

#     st.markdown("### DATA EXPLORER")

#     if not st.session_state.table_names:
#         refresh_tables()

#     if st.button("↻ Refresh table list", use_container_width=True):
#         refresh_tables()
#         st.cache_data.clear()
#         st.rerun()

#     options = [
#         SAMPLE_DATASET_LABEL
#     ] + st.session_state.table_names

#     if st.session_state.selected_dataset not in options:
#         st.session_state.selected_dataset = SAMPLE_DATASET_LABEL

#     selected_table = st.selectbox(
#         "Select dataset",
#         options=options,
#         key="selected_dataset",
#     )

#     st.markdown("**Active dataset**")

#     st.code(
#         selected_table,
#         language=None
#     )

#     if selected_table == SAMPLE_DATASET_LABEL:
#         st.caption(
#             "Local sample data · dashboard preview only"
#         )

#     else:
#         st.caption(
#             f"{len(st.session_state.table_names)} Databricks tables discovered"
#         )

#     st.divider()

#     st.markdown("### WORKSPACE CONTROLS")

#     if st.button(
#         "↻ Refresh dashboard data",
#         use_container_width=True
#     ):
#         load_dashboard_data.clear()
#         st.rerun()

#     if st.button(
#         "⌫ Clear AI conversation",
#         use_container_width=True
#     ):
#         st.session_state.chat_history = []
#         st.session_state.langchain_messages = []
#         st.rerun()

#     st.divider()

#     st.markdown("### SYSTEM STATUS")

#     st.success("NEXUS interface active")

#     st.caption(
#         "SQL workspace runs directly through the SQL executor."
#     )

#     st.caption(
#         "Natural-language requests use the LangGraph assistant."
#     )


# # ============================================================
# # 11. MAIN HEADER
# # ============================================================

# st.markdown(
#     """
#     <div class="nexus-header">
#         <div class="nexus-brand">
#             <div class="nexus-logo">◈</div>
#             <div>
#                 <div class="nexus-name">NEXUS AI</div>
#                 <div class="nexus-subtitle">INTELLIGENT ANALYTICS STUDIO</div>
#                 <div class="nexus-description">
#                     DATA EXPLORATION · SQL ANALYSIS · VISUAL INTELLIGENCE
#                 </div>
#             </div>
#         </div>

#         <div class="nexus-status">
#             <div class="nexus-status-title">● WORKSPACE ACTIVE</div>
#             <div class="nexus-status-subtitle">
#                 DATABRICKS CONNECTED VIA APP CONFIGURATION
#             </div>
#         </div>
#     </div>
#     """,
#     unsafe_allow_html=True,
# )


# # ============================================================
# # 12. MAIN WORKSPACE TABS
# # ============================================================

# overview_tab, sql_tab, ai_tab = st.tabs([
#     "📊  ANALYTICS DASHBOARD",
#     "⌨️  SQL ANALYTICS STUDIO",
#     "✦  NEXUS AI ASSISTANT",
# ])


# # ------------------------------------------------------------
# # ANALYTICS DASHBOARD
# # ------------------------------------------------------------

# with overview_tab:

#     display_dashboard(selected_table)


# # ------------------------------------------------------------
# # SQL ANALYTICS STUDIO
# # ------------------------------------------------------------

# with sql_tab:

#     st.markdown(
#         '<div class="section-kicker">WORKSPACE / QUERY EDITOR</div>',
#         unsafe_allow_html=True
#     )

#     st.markdown(
#         '<div class="section-title">SQL Analytics Studio</div>',
#         unsafe_allow_html=True
#     )

#     st.markdown(
#         '<div class="section-caption">Write SQL, execute it directly on Databricks, inspect the result set and build charts.</div>',
#         unsafe_allow_html=True,
#     )

#     if selected_table == SAMPLE_DATASET_LABEL:

#         st.info(
#             "Choose a Databricks table from the sidebar to run SQL queries."
#         )

#     else:

#         st.markdown(
#             f"**Current dataset:** `{selected_table}`"
#         )

#         default_query = (
#             f"SELECT *\nFROM {get_dataset_table(selected_table)}\nLIMIT 100;"
#             if not st.session_state.sql_editor_text
#             else st.session_state.sql_editor_text
#         )

#         with st.form(
#             "nexus_sql_editor_form",
#             clear_on_submit=False
#         ):

#             sql_query = st.text_area(
#                 "SQL editor",
#                 value=default_query,
#                 height=260,
#                 key="sql_editor_input",
#                 help="Use read-only SQL statements supported by your SQL executor.",
#                 placeholder="SELECT * FROM workspace.default.your_table LIMIT 100;",
#             )

#             row_col, run_col, clear_col = st.columns([2, 2, 1])

#             with row_col:

#                 sql_limit = st.selectbox(
#                     "Maximum returned rows",
#                     [100, 500, 1000, 5000],
#                     index=1,
#                 )

#             with run_col:

#                 st.markdown(
#                     "<div style='height:27px'></div>",
#                     unsafe_allow_html=True
#                 )

#                 run_sql = st.form_submit_button(
#                     "▶ Run query",
#                     use_container_width=True,
#                     type="primary"
#                 )

#             with clear_col:

#                 st.markdown(
#                     "<div style='height:27px'></div>",
#                     unsafe_allow_html=True
#                 )

#                 clear_sql = st.form_submit_button(
#                     "Clear",
#                     use_container_width=True
#                 )

#         if clear_sql:

#             st.session_state.sql_editor_text = ""
#             st.session_state.manual_sql_result = None
#             st.rerun()

#         if run_sql:

#             st.session_state.sql_editor_text = sql_query

#             if not sql_query.strip():

#                 st.warning("Enter a SQL query first.")

#             else:

#                 try:

#                     with st.spinner(
#                         "Executing query on Databricks..."
#                     ):

#                         st.session_state.manual_sql_result = execute_sql_query(
#                             sql_query.strip(),
#                             confirmed=False,
#                             limit=sql_limit,
#                         )

#                 except Exception as error:

#                     st.session_state.manual_sql_result = {
#                         "status": "ERROR",
#                         "error": str(error),
#                         "query": sql_query.strip(),
#                     }

#         if st.session_state.manual_sql_result is not None:

#             st.divider()

#             st.markdown("### Query results")

#             display_sql_results(
#                 st.session_state.manual_sql_result,
#                 key_prefix="manual_sql",
#             )


# # ------------------------------------------------------------
# # NEXUS AI ASSISTANT
# # ------------------------------------------------------------

# with ai_tab:

#     st.markdown(
#         '<div class="section-kicker">WORKSPACE / AI COPILOT</div>',
#         unsafe_allow_html=True
#     )

#     st.markdown(
#         '<div class="section-title">Ask NEXUS AI</div>',
#         unsafe_allow_html=True
#     )

#     st.markdown(
#         '<div class="section-caption">Ask questions about data quality, table comparisons, snapshots, records and SQL analysis.</div>',
#         unsafe_allow_html=True,
#     )

#     if selected_table == SAMPLE_DATASET_LABEL:

#         st.info(
#             "Select a Databricks table in the sidebar to activate the AI assistant."
#         )

#     else:

#         left_chat, right_context = st.columns(
#             [2.2, 1],
#             gap="large"
#         )

#         with right_context:

#             with st.container(border=True):

#                 st.markdown("#### Active context")

#                 st.markdown("**Selected table**")

#                 st.code(
#                     selected_table,
#                     language=None
#                 )

#                 st.markdown("**Capabilities**")

#                 st.caption("• Data quality checks")
#                 st.caption("• Snapshot history and comparison")
#                 st.caption("• Table-to-table comparison")
#                 st.caption("• Filtering and aggregation")
#                 st.caption("• SQL query analysis")
#                 st.caption("• Record inspection")

#         with left_chat:

#             with st.container(height=570, border=True):

#                 if not st.session_state.chat_history:

#                     st.markdown("### Welcome to NEXUS AI")

#                     st.caption(
#                         "Start by asking a question about the selected Databricks table."
#                     )

#                 for index, message in enumerate(
#                     st.session_state.chat_history
#                 ):

#                     with st.chat_message(message["role"]):

#                         st.markdown(message["content"])

#                         if message.get("chart_data") is not None:

#                             display_charts(
#                                 message["chart_data"],
#                                 key_prefix=f"history_chart_{index}",
#                             )

#                         for sql_index, sql_result in enumerate(
#                             message.get("sql_results", [])
#                         ):

#                             display_sql_results(
#                                 sql_result,
#                                 key_prefix=f"history_sql_{index}_{sql_index}",
#                             )

#             user_input = st.chat_input(
#                 "Ask NEXUS AI about your data...",
#                 key="nexus_chat_input",
#             )

#         if user_input:

#             st.session_state.chat_history.append({
#                 "role": "user",
#                 "content": user_input,
#             })

#             previous_messages = list(
#                 st.session_state.langchain_messages
#             )

#             try:

#                 conversation_messages = [
#                     msg for msg in previous_messages
#                     if not (
#                         isinstance(msg, SystemMessage)
#                         and str(msg.content).startswith(
#                             "ACTIVE_DATASET_CONTEXT:"
#                         )
#                     )
#                 ]

#                 conversation_messages.append(
#                     SystemMessage(
#                         content=f"ACTIVE_DATASET_CONTEXT: {selected_table}"
#                     )
#                 )

#                 conversation_messages.append(
#                     HumanMessage(content=user_input)
#                 )

#                 with st.spinner(
#                     "NEXUS AI is analyzing your request..."
#                 ):

#                     response = graph.invoke({
#                         "messages": conversation_messages
#                     })

#                 messages = response.get("messages", [])

#                 assistant_response = ""

#                 for message in reversed(messages):

#                     if (
#                         isinstance(message, AIMessage)
#                         and message.content
#                     ):
#                         assistant_response = message.content
#                         break

#                 if not assistant_response:

#                     assistant_response = (
#                         "The agent completed the request but did not "
#                         "return a text response."
#                     )

#                 sql_results = []
#                 chart_data = None

#                 for tool_message in messages:

#                     if getattr(tool_message, "type", "") != "tool":
#                         continue

#                     parsed = parse_tool_output(
#                         tool_message.content
#                     )

#                     if (
#                         getattr(tool_message, "name", "")
#                         == "execute_sql_tool"
#                         and isinstance(parsed, dict)
#                     ):
#                         sql_results.append(parsed)

#                     if (
#                         chart_data is None
#                         and parsed is not None
#                         and create_chart_specs(parsed)
#                     ):
#                         chart_data = parsed

#                 st.session_state.langchain_messages = messages

#                 st.session_state.chat_history.append({
#                     "role": "assistant",
#                     "content": assistant_response,
#                     "chart_data": chart_data,
#                     "sql_results": sql_results,
#                 })

#                 st.rerun()

#             except Exception as error:

#                 st.session_state.langchain_messages = previous_messages

#                 error_message = (
#                     "An error occurred while processing your request:\n\n"
#                     f"`{error}`"
#                 )

#                 st.session_state.chat_history.append({
#                     "role": "assistant",
#                     "content": error_message,
#                 })

#                 st.rerun()


# # ============================================================
# # 13. FOOTER
# # ============================================================

# st.markdown(
#     """
#     <div style="text-align:center;padding:25px 0 8px;color:#64748b;
#                 font-size:10px;letter-spacing:2px;">
#         ◈ NEXUS AI · ANALYTICS STUDIO · POWERED BY DATABRICKS
#     </div>
#     """,
#     unsafe_allow_html=True,
# )
