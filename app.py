
import streamlit as st
import plotly.graph_objects as go
import pandas as pd
import json
import ast
import html
from datetime import datetime


from langchain_core.messages import (
    HumanMessage,
    AIMessage,
    SystemMessage
)

from agent.graph import graph

from pipeline.data_query import (
    get_schema_tables,
    get_dataset_info,
    get_dataset_table,
    execute_select,
    quote_column
)


# ============================================================
# 1. PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="NEXUS AI | Data Quality Control Center",
    page_icon="◈",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ============================================================
# 2. SAMPLE DATASET
# ============================================================

SAMPLE_DATASET_LABEL = "Sample Tickets (Built-in)"


@st.cache_data
def get_sample_data():

    sample_data = [
        {
            "ticket_id": 1001,
            "subject": "Unable to login",
            "priority": "High",
            "queue": "Technical Support",
            "status": "Open",
            "language": "English",
            "created_date": "2026-11-01",
            "resolution_time": 0,
            "satisfaction_score": 2
        },
        {
            "ticket_id": 1002,
            "subject": "Payment failed",
            "priority": "High",
            "queue": "Billing and Payments",
            "status": "Closed",
            "language": "English",
            "created_date": "2026-11-02",
            "resolution_time": 45,
            "satisfaction_score": 4
        },
        {
            "ticket_id": 1003,
            "subject": "Product information",
            "priority": "Low",
            "queue": "Sales and Pre-Sales",
            "status": "Open",
            "language": "English",
            "created_date": "2026-11-03",
            "resolution_time": 0,
            "satisfaction_score": 3
        },
        {
            "ticket_id": 1004,
            "subject": "Account locked",
            "priority": "Critical",
            "queue": "Technical Support",
            "status": "Pending",
            "language": "French",
            "created_date": "2026-11-04",
            "resolution_time": 120,
            "satisfaction_score": None
        },
        {
            "ticket_id": 1005,
            "subject": "Refund request",
            "priority": "Medium",
            "queue": "Billing and Payments",
            "status": "Closed",
            "language": "English",
            "created_date": "2026-11-05",
            "resolution_time": 60,
            "satisfaction_score": 5
        },
        {
            "ticket_id": 1006,
            "subject": "Application error",
            "priority": "High",
            "queue": "Technical Support",
            "status": "Open",
            "language": "Spanish",
            "created_date": "2026-11-06",
            "resolution_time": 0,
            "satisfaction_score": 2
        },
        {
            "ticket_id": 1007,
            "subject": "Invoice correction",
            "priority": "Low",
            "queue": "Billing and Payments",
            "status": "Closed",
            "language": "English",
            "created_date": "2026-11-07",
            "resolution_time": 30,
            "satisfaction_score": 4
        },
        {
            "ticket_id": 1008,
            "subject": "Subscription issue",
            "priority": "Medium",
            "queue": "Sales and Pre-Sales",
            "status": "Pending",
            "language": "German",
            "created_date": "2026-11-08",
            "resolution_time": 90,
            "satisfaction_score": 3
        },
        {
            "ticket_id": 1009,
            "subject": "Server unavailable",
            "priority": "Critical",
            "queue": "Technical Support",
            "status": "Open",
            "language": "English",
            "created_date": "2026-11-09",
            "resolution_time": 0,
            "satisfaction_score": None
        },
        {
            "ticket_id": 1010,
            "subject": "Wrong transaction",
            "priority": "High",
            "queue": "Billing and Payments",
            "status": "Closed",
            "language": "French",
            "created_date": "2026-11-10",
            "resolution_time": 75,
            "satisfaction_score": 1
        },
        {
            "ticket_id": 1011,
            "subject": "Product demo",
            "priority": "Low",
            "queue": "Sales and Pre-Sales",
            "status": "Closed",
            "language": "English",
            "created_date": "2026-11-11",
            "resolution_time": 25,
            "satisfaction_score": 5
        },
        {
            "ticket_id": 1012,
            "subject": "Password reset",
            "priority": "Medium",
            "queue": "Technical Support",
            "status": "Pending",
            "language": "Spanish",
            "created_date": "2026-11-12",
            "resolution_time": 50,
            "satisfaction_score": 3
        },
        {
            "ticket_id": 1013,
            "subject": "Duplicate charge",
            "priority": "High",
            "queue": "Billing and Payments",
            "status": "Open",
            "language": "English",
            "created_date": "2026-11-13",
            "resolution_time": 0,
            "satisfaction_score": 2
        },
        {
            "ticket_id": 1014,
            "subject": "Feature request",
            "priority": "Low",
            "queue": "Sales and Pre-Sales",
            "status": "Closed",
            "language": "German",
            "created_date": "2026-11-14",
            "resolution_time": 40,
            "satisfaction_score": 4
        },
        {
            "ticket_id": 1015,
            "subject": "Network issue",
            "priority": "Critical",
            "queue": "Technical Support",
            "status": "Open",
            "language": "English",
            "created_date": "2026-11-15",
            "resolution_time": 0,
            "satisfaction_score": None
        },
        {
            "ticket_id": 1016,
            "subject": "Billing clarification",
            "priority": "Medium",
            "queue": "Billing and Payments",
            "status": "Closed",
            "language": "French",
            "created_date": "2026-11-16",
            "resolution_time": 35,
            "satisfaction_score": 4
        }
    ]

    # Add one exact duplicate record for testing
    sample_data.append(sample_data[0].copy())

    return pd.DataFrame(sample_data)


# ============================================================
# 3. DARK THEME
# ============================================================

st.markdown("""
<style>

.stApp {
    background:
        radial-gradient(circle at 10% 10%, #10243b 0%, transparent 35%),
        radial-gradient(circle at 90% 20%, #082f49 0%, transparent 30%),
        linear-gradient(135deg, #020617, #080f1e 55%, #020617);
    color: #F8FAFC;
}

.stApp p,
.stApp span,
.stApp label,
.stApp li,
.stApp .stMarkdown {
    color: #E2E8F0;
}

.stApp h1, .stApp h2, .stApp h3, .stApp h4 {
    color: #F8FAFC;
}

[data-testid="stSidebar"] {
    background: linear-gradient(180deg, #071426, #020617);
    border-right: 1px solid rgba(34,211,238,0.25);
}

[data-testid="stSidebar"] p,
[data-testid="stSidebar"] span,
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] h1,
[data-testid="stSidebar"] h2,
[data-testid="stSidebar"] h3 {
    color: #F1F5F9;
}

div[data-testid="stChatMessage"] {
    background: rgba(15,23,42,0.85);
    border: 1px solid rgba(34,211,238,0.25);
    border-radius: 14px;
    padding: 14px;
    margin-bottom: 12px;
}

div[data-testid="stChatMessage"] p {
    color: #F1F5F9;
}

[data-testid="stChatInput"] textarea {
    color: #F8FAFC;
    background: #0F172A;
}

.stButton > button {
    background: linear-gradient(135deg,#0891B2,#2563EB);
    color: white;
    border: 1px solid #22D3EE;
    border-radius: 9px;
    font-weight: 600;
}

.stButton > button:hover {
    border-color: #67E8F9;
    box-shadow: 0 0 15px rgba(34,211,238,0.35);
}

.stSelectbox div[data-baseweb="select"] {
    background: #0F172A;
}

.stSelectbox div[data-baseweb="select"] * {
    color: #F8FAFC;
}

.stTextInput input,
.stTextArea textarea {
    background: #0F172A;
    color: #F8FAFC;
    border: 1px solid rgba(34,211,238,0.4);
}

[data-testid="stMetric"] {
    background: rgba(15,23,42,0.85);
    border: 1px solid rgba(34,211,238,0.25);
    border-radius: 12px;
    padding: 15px;
}

[data-testid="stMetricLabel"] {
    color: #CBD5E1;
}

[data-testid="stMetricValue"] {
    color: #F8FAFC;
}

[data-testid="stDataFrame"] {
    border: 1px solid rgba(34,211,238,0.25);
    border-radius: 10px;
}

hr {
    border-color: rgba(34,211,238,0.3);
}

footer, #MainMenu {
    visibility: hidden;
}

.nexus-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 20px;
    padding: 23px 26px;
    margin-bottom: 20px;
    background: linear-gradient(
        110deg,
        rgba(8,47,73,0.85),
        rgba(15,23,42,0.95),
        rgba(23,37,84,0.85)
    );
    border: 1px solid rgba(34,211,238,0.45);
    border-radius: 16px;
    box-shadow: 0 0 25px rgba(8,145,178,0.15);
}

.nexus-brand {
    display: flex;
    align-items: center;
    gap: 17px;
}

.nexus-logo {
    display: flex;
    align-items: center;
    justify-content: center;
    width: 58px;
    height: 58px;
    border-radius: 14px;
    background: linear-gradient(135deg,#083344,#172554);
    border: 1px solid #22D3EE;
    color: #22D3EE;
    font-size: 32px;
}

.nexus-name {
    font-size: 29px;
    font-weight: 850;
    letter-spacing: 2px;
    color: #F8FAFC;
}

.nexus-subtitle {
    margin-top: 4px;
    font-size: 10px;
    letter-spacing: 2px;
    color: #22D3EE;
}

.nexus-description {
    margin-top: 7px;
    font-size: 11px;
    color: #CBD5E1;
}

.nexus-status {
    text-align: right;
    padding: 11px 15px;
    background: rgba(6,78,59,0.35);
    border: 1px solid rgba(52,211,153,0.4);
    border-radius: 10px;
}

.nexus-status-title {
    color: #34D399;
    font-size: 11px;
    font-weight: 700;
}

.nexus-status-subtitle {
    color: #CBD5E1;
    font-size: 10px;
    margin-top: 5px;
}

@media (max-width: 700px) {
    .nexus-header {
        flex-direction: column;
        align-items: flex-start;
    }

    .nexus-status {
        text-align: left;
        width: 100%;
    }
}

</style>
""", unsafe_allow_html=True)


# ============================================================
# 4. SESSION STATE
# ============================================================

defaults = {
    "chat_history": [],
    "langchain_messages": [],
    "table_names": [],
    "selected_dataset": SAMPLE_DATASET_LABEL
}

for key, value in defaults.items():

    if key not in st.session_state:
        st.session_state[key] = value


# ============================================================
# 5. TABLE NAME EXTRACTION
# ============================================================

def extract_table_names(result):

    names = []

    def process(item):

        if isinstance(item, str):
            names.append(item)
            return

        if isinstance(item, dict):

            table_name = (
                item.get("table_name")
                or item.get("tableName")
                or item.get("name")
                or item.get("full_name")
                or item.get("fullName")
            )

            if table_name:
                names.append(str(table_name))

            for key in ["tables", "data", "results", "items"]:
                if key in item:
                    process(item[key])

        elif isinstance(item, (list, tuple)):

            for value in item:
                process(value)

    process(result)

    cleaned = []

    for name in names:

        name = name.strip()

        if not name:
            continue

        if name.endswith("___online_index_view"):
            continue

        if name.startswith("event_log_"):
            continue

        if name not in cleaned:
            cleaned.append(name)

    return cleaned


def refresh_tables():

    try:

        result = get_schema_tables()

        st.session_state.table_names = extract_table_names(result)

    except Exception as error:

        st.session_state.table_names = []
        st.error(f"Unable to load Databricks tables: {error}")


# ============================================================
# 6. DASHBOARD DATA LOADER
# ============================================================

@st.cache_data(ttl=25, show_spinner=False)
def load_dashboard_data(table_name):

    # --------------------------------------------------------
    # SAMPLE DATASET
    # --------------------------------------------------------

    if table_name == SAMPLE_DATASET_LABEL:

        df = get_sample_data()

        schema = []

        for column in df.columns:

            schema.append({
                "column_name": column,
                "data_type": str(df[column].dtype)
            })

        null_counts = {
            column: int(count)
            for column, count in df.isnull().sum().items()
        }

        total_nulls = sum(null_counts.values())

        duplicate_count = int(df.duplicated().sum())

        chart_column = "priority"

        chart_data = (
            df[chart_column]
            .fillna("(NULL)")
            .astype(str)
            .value_counts()
            .head(10)
            .reset_index()
        )

        chart_data.columns = [
            "category",
            "record_count"
        ]

        chart_data = chart_data.to_dict("records")

        return {
            "table_name": table_name,
            "total_rows": len(df),
            "total_columns": len(df.columns),
            "schema": schema,
            "preview": df.to_dict("records"),
            "null_counts": null_counts,
            "total_nulls": total_nulls,
            "duplicate_count": duplicate_count,
            "duplicate_error": None,
            "chart_column": chart_column,
            "chart_data": chart_data,
            "last_updated": datetime.now().strftime(
                "%d %b %Y, %I:%M:%S %p"
            ),
            "source": "sample"
        }

    # --------------------------------------------------------
    # DATABRICKS DATASET
    # --------------------------------------------------------

    info = get_dataset_info(table_name)

    schema = info["columns"]

    full_table = get_dataset_table(table_name)

    total_rows = info["total_records"]

    total_columns = len(schema)

    # GET LATEST TABLE PREVIEW

    preview_query = f"""
        SELECT *
        FROM {full_table}
        LIMIT 100
    """

    preview = execute_select(preview_query)

    # CALCULATE NULL VALUES

    null_counts = {}

    total_nulls = 0

    if schema:

        null_expressions = []

        for index, column in enumerate(schema):

            column_name = column["column_name"]

            null_expressions.append(
                f"""
                SUM(
                    CASE
                        WHEN {quote_column(column_name)} IS NULL
                        THEN 1
                        ELSE 0
                    END
                ) AS null_{index}
                """
            )

        null_query = f"""
            SELECT
                {", ".join(null_expressions)}
            FROM {full_table}
        """

        null_result = execute_select(null_query)

        if null_result:

            result_row = null_result[0]

            for index, column in enumerate(schema):

                count = result_row.get(f"null_{index}") or 0

                count = int(count)

                null_counts[column["column_name"]] = count

                total_nulls += count

    # CALCULATE DUPLICATE ROWS

    duplicate_count = None
    duplicate_error = None

    if schema:

        try:

            group_columns = ", ".join(
                quote_column(column["column_name"])
                for column in schema
            )

            duplicate_query = f"""
                SELECT
                    COALESCE(SUM(duplicate_rows), 0)
                    AS duplicate_count
                FROM (
                    SELECT
                        COUNT(*) - 1 AS duplicate_rows
                    FROM {full_table}
                    GROUP BY {group_columns}
                    HAVING COUNT(*) > 1
                ) duplicate_records
            """

            duplicate_result = execute_select(
                duplicate_query
            )

            if duplicate_result:

                duplicate_count = int(
                    duplicate_result[0]["duplicate_count"] or 0
                )

        except Exception as error:

            duplicate_error = str(error)

    # GENERATE CATEGORY DISTRIBUTION

    chart_column = None

    for column in schema:

        data_type = column["data_type"].lower()

        if any(
            value in data_type
            for value in [
                "string",
                "boolean",
                "date",
                "timestamp"
            ]
        ):

            chart_column = column["column_name"]
            break

    if chart_column is None:

        for column in schema:

            data_type = column["data_type"].lower()

            if any(
                value in data_type
                for value in [
                    "int",
                    "bigint",
                    "double",
                    "float",
                    "decimal",
                    "smallint"
                ]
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
        "total_columns": total_columns,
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
        "source": "databricks"
    }


# ============================================================
# 7. DISPLAY DASHBOARD
# ============================================================

@st.fragment(run_every="30s")
def render_dashboard(table_name):

    st.markdown("## ◈ DATASET OVERVIEW")

    st.caption(f"Selected dataset: {table_name}")

    try:

        with st.spinner("Loading dataset..."):

            data = load_dashboard_data(table_name)

        # DASHBOARD STATUS

        col_status, col_time = st.columns([2, 2])

        with col_status:

            if data["source"] == "sample":

                st.markdown(
                    "<span style='color:#FBBF24;'>● SAMPLE DATA</span>",
                    unsafe_allow_html=True
                )

            else:

                st.markdown(
                    "<span style='color:#34D399;'>● LIVE DATA</span>",
                    unsafe_allow_html=True
                )

        with col_time:

            st.caption(
                f"Last dashboard refresh: {data['last_updated']}"
            )

        if data["source"] == "sample":

            st.info(
                "You are viewing built-in sample data. "
                "This dataset is stored locally in the application "
                "and is not uploaded to Databricks."
            )

        st.divider()

        # KPI METRICS

        st.markdown("### ◈ TABLE STATISTICS")

        c1, c2, c3, c4 = st.columns(4)

        with c1:
            st.metric(
                "Total Rows",
                f"{data['total_rows']:,}"
            )

        with c2:
            st.metric(
                "Total Columns",
                f"{data['total_columns']:,}"
            )

        with c3:
            st.metric(
                "Total Null Values",
                f"{data['total_nulls']:,}"
            )

        with c4:

            if data["duplicate_count"] is not None:

                st.metric(
                    "Duplicate Rows",
                    f"{data['duplicate_count']:,}"
                )

            else:

                st.metric(
                    "Duplicate Rows",
                    "Unavailable"
                )

        st.divider()

        # DASHBOARD TABS

        overview_tab, preview_tab, schema_tab, quality_tab = st.tabs([
            "📊 Overview",
            "📋 Data Preview",
            "🧱 Schema",
            "🔍 Data Quality"
        ])

        # ----------------------------------------------------
        # OVERVIEW TAB
        # ----------------------------------------------------

        with overview_tab:

            st.markdown("### ◈ DATA DISTRIBUTION")

            if data["chart_data"]:

                chart_df = pd.DataFrame(data["chart_data"])

                labels = chart_df["category"].astype(str).tolist()

                values = chart_df["record_count"].tolist()

                chart_col1, chart_col2 = st.columns(2)

                with chart_col1:

                    st.markdown("**Bar Chart**")

                    bar_fig = go.Figure()

                    bar_fig.add_trace(
                        go.Bar(
                            x=labels,
                            y=values,
                            marker=dict(
                                color=values,
                                colorscale=[
                                    [0, "#0891b2"],
                                    [1, "#2563eb"]
                                ],
                                line=dict(
                                    color="#22d3ee",
                                    width=1
                                )
                            ),
                            text=values,
                            textposition="auto"
                        )
                    )

                    bar_fig.update_layout(
                        title=f"Records by {data['chart_column']}",
                        paper_bgcolor="rgba(0,0,0,0)",
                        plot_bgcolor="rgba(15,23,42,0.85)",
                        font=dict(color="#F1F5F9"),
                        xaxis=dict(
                            color="#E2E8F0",
                            gridcolor="rgba(148,163,184,0.15)"
                        ),
                        yaxis=dict(
                            title="Record Count",
                            color="#E2E8F0",
                            gridcolor="rgba(148,163,184,0.15)"
                        ),
                        height=380,
                        margin=dict(l=15, r=15, t=55, b=50)
                    )

                    st.plotly_chart(
                        bar_fig,
                        use_container_width=True,
                        key=f"dashboard_bar_{table_name}"
                    )

                with chart_col2:

                    st.markdown("**Pie Chart**")

                    pie_fig = go.Figure()

                    pie_fig.add_trace(
                        go.Pie(
                            labels=labels,
                            values=values,
                            hole=0.4,
                            textinfo="label+percent",
                            marker=dict(
                                colors=[
                                    "#0891b2",
                                    "#2563eb",
                                    "#06b6d4",
                                    "#8b5cf6",
                                    "#14b8a6",
                                    "#f59e0b",
                                    "#ec4899",
                                    "#64748b",
                                    "#a855f7",
                                    "#0d9488"
                                ],
                                line=dict(
                                    color="#020617",
                                    width=2
                                )
                            )
                        )
                    )

                    pie_fig.update_layout(
                        title=f"Distribution by {data['chart_column']}",
                        paper_bgcolor="rgba(0,0,0,0)",
                        font=dict(color="#F8FAFC"),
                        height=380,
                        margin=dict(l=10, r=10, t=55, b=20)
                    )

                    st.plotly_chart(
                        pie_fig,
                        use_container_width=True,
                        key=f"dashboard_pie_{table_name}"
                    )

                st.caption(
                    f"Charts are based on the top 10 values "
                    f"of column: {data['chart_column']}."
                )

            else:

                st.info(
                    "No suitable column was found for category charts."
                )

            # NULL DISTRIBUTION CHART

            st.markdown("### ◈ NULL VALUE DISTRIBUTION")

            non_zero_nulls = {
                key: value
                for key, value in data["null_counts"].items()
                if value > 0
            }

            if non_zero_nulls:

                null_fig = go.Figure()

                null_fig.add_trace(
                    go.Bar(
                        x=list(non_zero_nulls.keys()),
                        y=list(non_zero_nulls.values()),
                        marker_color="#F59E0B",
                        text=list(non_zero_nulls.values()),
                        textposition="auto"
                    )
                )

                null_fig.update_layout(
                    paper_bgcolor="rgba(0,0,0,0)",
                    plot_bgcolor="rgba(15,23,42,0.85)",
                    font=dict(color="#F1F5F9"),
                    yaxis_title="Null Count",
                    height=350
                )

                st.plotly_chart(
                    null_fig,
                    use_container_width=True,
                    key=f"null_chart_{table_name}"
                )

            else:

                st.success("No null values found in this table.")

        # ----------------------------------------------------
        # DATA PREVIEW TAB
        # ----------------------------------------------------

        with preview_tab:

            st.markdown("### ◈ TABLE RECORDS")

            if data["source"] == "sample":

                st.caption(
                    "Built-in sample ticket dataset. "
                    "All sample records are displayed below."
                )

            else:

                st.caption(
                    "Showing up to 100 records from the selected table."
                )

            if data["preview"]:

                preview_df = pd.DataFrame(data["preview"])

                st.dataframe(
                    preview_df,
                    use_container_width=True,
                    hide_index=True,
                    height=450
                )

                st.caption(
                    f"Showing {len(preview_df)} records."
                )

                # DOWNLOAD DATASET

                csv_data = preview_df.to_csv(index=False).encode("utf-8")

                st.download_button(
                    "⬇ Download Table as CSV",
                    data=csv_data,
                    file_name="nexus_sample_or_table_data.csv",
                    mime="text/csv"
                )

            else:

                st.info("The selected table contains no records.")

        # ----------------------------------------------------
        # SCHEMA TAB
        # ----------------------------------------------------

        with schema_tab:

            st.markdown("### ◈ TABLE STRUCTURE")

            if data["schema"]:

                schema_df = pd.DataFrame(data["schema"])

                schema_df.columns = [
                    "Column Name",
                    "Data Type"
                ]

                st.dataframe(
                    schema_df,
                    use_container_width=True,
                    hide_index=True
                )

                st.metric(
                    "Total Columns",
                    len(data["schema"])
                )

            else:

                st.info("No schema information available.")

        # ----------------------------------------------------
        # DATA QUALITY TAB
        # ----------------------------------------------------

        with quality_tab:

            st.markdown("### ◈ DATA QUALITY REPORT")

            total_cells = (
                data["total_rows"] * data["total_columns"]
            )

            if total_cells > 0:

                completeness = (
                    (total_cells - data["total_nulls"])
                    / total_cells
                ) * 100

            else:

                completeness = 100.0

            q1, q2 = st.columns(2)

            with q1:

                st.metric(
                    "Data Completeness",
                    f"{completeness:.2f}%"
                )

            with q2:

                st.metric(
                    "Null Values",
                    f"{data['total_nulls']:,}"
                )

            st.progress(
                max(0.0, min(completeness / 100, 1.0))
            )

            st.markdown("#### Null Values by Column")

            if data["null_counts"]:

                null_df = pd.DataFrame([
                    {
                        "Column": column,
                        "Null Count": count
                    }
                    for column, count
                    in data["null_counts"].items()
                ])

                st.dataframe(
                    null_df,
                    use_container_width=True,
                    hide_index=True
                )

            if data["duplicate_count"] is not None:

                st.markdown("#### Duplicate Records")

                if data["duplicate_count"] == 0:

                    st.success("No duplicate rows detected.")

                else:

                    st.warning(
                        f"{data['duplicate_count']:,} duplicate rows detected."
                    )

            elif data["duplicate_error"]:

                st.warning(
                    "Duplicate calculation was unavailable. "
                    "The table may contain data types that cannot "
                    "be grouped by in the current query."
                )

    except Exception as error:

        st.error(
            f"Unable to load dashboard data: {error}"
        )

        st.info(
            "Check your Databricks connection, table permissions, "
            "and selected table name."
        )


# ============================================================
# 8. CHAT CHART HELPERS
# ============================================================

def parse_tool_output(content):

    if isinstance(content, (dict, list)):
        return content

    if not isinstance(content, str):
        return None

    try:
        return json.loads(content)

    except Exception:
        pass

    try:
        return ast.literal_eval(content)

    except Exception:
        return None


def find_dict_with_keys(data, required_keys):

    if isinstance(data, dict):

        if all(key in data for key in required_keys):
            return data

        for value in data.values():

            result = find_dict_with_keys(
                value,
                required_keys
            )

            if result is not None:
                return result

    elif isinstance(data, list):

        for item in data:

            result = find_dict_with_keys(
                item,
                required_keys
            )

            if result is not None:
                return result

    return None


def find_number(data, possible_keys):

    if isinstance(data, dict):

        for key in possible_keys:

            if key in data:

                value = data[key]

                if isinstance(value, (int, float)):
                    return value

        for value in data.values():

            result = find_number(
                value,
                possible_keys
            )

            if result is not None:
                return result

    elif isinstance(data, list):

        for item in data:

            result = find_number(
                item,
                possible_keys
            )

            if result is not None:
                return result

    return None


def create_chart_specs(data):

    charts = []

    if not isinstance(data, (dict, list)):
        return charts

    null_data = find_dict_with_keys(
        data,
        ["null_values"]
    )

    if null_data:

        values = null_data.get("null_values")

        if isinstance(values, dict) and values:

            numeric_values = {
                key: value
                for key, value in values.items()
                if isinstance(value, (int, float))
            }

            if numeric_values:

                charts.append({
                    "title": "Null Value Distribution",
                    "labels": list(numeric_values.keys()),
                    "values": list(numeric_values.values())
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
            "title": "Aggregation Validation Results",
            "labels": [
                "Matched",
                "Count Mismatches",
                "Missing in Gold",
                "Extra in Gold"
            ],
            "values": [
                summary.get("matched", 0),
                summary.get("count_mismatches", 0),
                summary.get("missing_in_gold", 0),
                summary.get("extra_in_gold", 0)
            ]
        })

    record_comparison = find_dict_with_keys(
        data,
        ["snapshot_1", "snapshot_2"]
    )

    if record_comparison:

        first = record_comparison.get("snapshot_1")
        second = record_comparison.get("snapshot_2")

        if isinstance(first, dict) and isinstance(second, dict):

            count1 = find_number(
                first,
                ["total_rows", "record_count", "row_count"]
            )

            count2 = find_number(
                second,
                ["total_rows", "record_count", "row_count"]
            )

            if count1 is not None and count2 is not None:

                charts.append({
                    "title": "Snapshot Record Comparison",
                    "labels": ["Snapshot 1", "Snapshot 2"],
                    "values": [count1, count2]
                })

    return charts


# ============================================================
# 9. DISPLAY CHAT CHARTS
# ============================================================

def display_charts(data):

    charts = create_chart_specs(data)

    if not charts:
        return

    st.markdown("### ◈ DATA VISUALIZATION")

    for index, chart in enumerate(charts):

        labels = chart["labels"]
        values = chart["values"]

        if not values or len(labels) != len(values):
            continue

        st.markdown(f"#### {chart['title']}")

        col1, col2 = st.columns(2)

        with col1:

            bar_fig = go.Figure()

            bar_fig.add_trace(
                go.Bar(
                    x=labels,
                    y=values,
                    marker_color="#0891B2",
                    text=values,
                    textposition="auto"
                )
            )

            bar_fig.update_layout(
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(15,23,42,0.85)",
                font=dict(color="#F1F5F9"),
                height=350
            )

            st.plotly_chart(
                bar_fig,
                use_container_width=True,
                key=f"chat_bar_{index}"
            )

        with col2:

            pie_data = [
                (label, value)
                for label, value in zip(labels, values)
                if isinstance(value, (int, float)) and value > 0
            ]

            if pie_data:

                pie_fig = go.Figure()

                pie_fig.add_trace(
                    go.Pie(
                        labels=[item[0] for item in pie_data],
                        values=[item[1] for item in pie_data],
                        hole=0.35,
                        textinfo="label+percent"
                    )
                )

                pie_fig.update_layout(
                    paper_bgcolor="rgba(0,0,0,0)",
                    font=dict(color="#F8FAFC"),
                    height=350
                )

                st.plotly_chart(
                    pie_fig,
                    use_container_width=True,
                    key=f"chat_pie_{index}"
                )

        st.divider()


# ============================================================
# 10. SIDEBAR
# ============================================================

with st.sidebar:

    # Use st.html to render HTML instead of showing its source

    st.html("""
    <div style="
        display:flex;
        align-items:center;
        gap:12px;
        padding:8px 0 20px 0;
    ">
        <div style="
            background:linear-gradient(135deg,#083344,#172554);
            border:1px solid #22d3ee;
            border-radius:12px;
            padding:9px;
            font-size:25px;
            color:#22d3ee;
        ">
            ◈
        </div>

        <div>
            <div style="
                font-size:21px;
                font-weight:800;
                color:#F8FAFC;
            ">
                NEXUS AI
            </div>

            <div style="
                font-size:9px;
                letter-spacing:2px;
                color:#22D3EE;
            ">
                INTELLIGENCE SYSTEM
            </div>
        </div>
    </div>
    """)

    st.divider()

    st.markdown("### ◈ DATA EXPLORER")

    if not st.session_state.table_names:
        refresh_tables()

    if st.button(
        "⟳ Refresh Tables",
        use_container_width=True
    ):

        refresh_tables()
        st.cache_data.clear()
        st.rerun()

    # Sample dataset appears first in the selector

    dataset_options = [
        SAMPLE_DATASET_LABEL
    ] + st.session_state.table_names

    if st.session_state.selected_dataset not in dataset_options:

        st.session_state.selected_dataset = SAMPLE_DATASET_LABEL

    selected_table = st.selectbox(
        "Available Datasets",
        options=dataset_options,
        key="selected_dataset"
    )

    # Active dataset display

    if selected_table == SAMPLE_DATASET_LABEL:

        st.html("""
        <div style="
            background:rgba(120,53,15,0.25);
            border:1px solid rgba(251,191,36,0.5);
            border-radius:10px;
            padding:12px;
            margin-top:10px;
        ">
            <div style="
                font-size:10px;
                letter-spacing:1px;
                color:#FBBF24;
            ">
                ACTIVE DATASET
            </div>

            <div style="
                font-size:13px;
                color:#F8FAFC;
                font-weight:600;
                overflow-wrap:anywhere;
                margin-top:6px;
            ">
                Sample Tickets (Built-in)
            </div>
        </div>
        """)

        st.caption("Local sample dataset · 17 records")

    else:

        st.html(f"""
        <div style="
            background:rgba(8,47,73,0.75);
            border:1px solid rgba(34,211,238,0.45);
            border-radius:10px;
            padding:12px;
            margin-top:10px;
        ">
            <div style="
                font-size:10px;
                letter-spacing:1px;
                color:#22D3EE;
            ">
                ACTIVE DATASET
            </div>

            <div style="
                font-size:13px;
                color:#F8FAFC;
                font-weight:600;
                overflow-wrap:anywhere;
                margin-top:6px;
            ">
                {html.escape(str(selected_table))}
            </div>
        </div>
        """)

        st.caption(
            f"{len(st.session_state.table_names)} Databricks tables available"
        )

    st.divider()

    st.markdown("### ◈ DASHBOARD SETTINGS")

    if selected_table == SAMPLE_DATASET_LABEL:

        st.caption("Sample data is stored locally.")

    else:

        st.caption("Dashboard refresh interval: 30 seconds")

    if st.button(
        "⟳ Refresh Dashboard Now",
        use_container_width=True
    ):

        st.cache_data.clear()
        st.rerun()

    st.divider()

    st.markdown("### ◈ AVAILABLE OPERATIONS")

    operations = [
        "Table Comparison",
        "Snapshot History",
        "Snapshot Comparison",
        "Null Value Analysis",
        "Duplicate Detection",
        "Schema Validation",
        "Data Type Validation",
        "Aggregation Validation",
        "Data Exploration"
    ]

    for operation in operations:

        st.markdown(
            f"<div style='padding:5px 0;color:#CBD5E1;font-size:13px;'>"
            f"<span style='color:#22D3EE;'>●</span> "
            f"{html.escape(operation)}</div>",
            unsafe_allow_html=True
        )

    st.divider()

    st.markdown("### ◈ SYSTEM STATUS")

    st.success("AI Assistant Interface Active")

    if st.button(
        "⌫ Clear Conversation",
        use_container_width=True
    ):

        st.session_state.chat_history = []
        st.session_state.langchain_messages = []

        st.rerun()


# ============================================================
# 11. MAIN HEADER
# ============================================================

st.html("""
<div class="nexus-header">

    <div class="nexus-brand">

        <div class="nexus-logo">
            ◈
        </div>

        <div>

            <div class="nexus-name">
                NEXUS AI
            </div>

            <div class="nexus-subtitle">
                DATA QUALITY CONTROL CENTER
            </div>

            <div class="nexus-description">
                INTELLIGENT DATA MONITORING · ANALYSIS · VALIDATION
            </div>

        </div>

    </div>

    <div class="nexus-status">

        <div class="nexus-status-title">
            ● SYSTEM ACTIVE
        </div>

        <div class="nexus-status-subtitle">
            DATABRICKS PLATFORM
        </div>

    </div>

</div>
""")


# ============================================================
# 12. DASHBOARD
# ============================================================

render_dashboard(selected_table)


# ============================================================
# 13. CHATBOT
# ============================================================

st.divider()

st.markdown("## ◈ NEXUS AI CHATBOT")

st.caption(
    "Ask questions, analyze data, compare tables, "
    "and check data quality."
)

if selected_table == SAMPLE_DATASET_LABEL:

    st.info(
        "The built-in sample dataset is currently available "
        "in the dashboard. Chatbot tools use Databricks tables. "
        "Select a Databricks table in the sidebar to use the chatbot."
    )

# DISPLAY PREVIOUS CONVERSATION

for message in st.session_state.chat_history:

    with st.chat_message(message["role"]):

        st.markdown(message["content"])

        if message.get("chart_data") is not None:

            display_charts(message["chart_data"])


# CHAT INPUT

user_input = st.chat_input(
    "Ask NEXUS AI about your Databricks data...",
    disabled=(selected_table == SAMPLE_DATASET_LABEL)
)


# ============================================================
# 14. LANGGRAPH EXECUTION
# ============================================================

if user_input:

    st.session_state.chat_history.append({
        "role": "user",
        "content": user_input
    })

    with st.chat_message("user"):
        st.markdown(user_input)

    previous_messages = list(
        st.session_state.langchain_messages
    )

    try:

        # Remove old active dataset context

        conversation_messages = [
            message
            for message in previous_messages
            if not (
                isinstance(message, SystemMessage)
                and str(message.content).startswith(
                    "ACTIVE_DATASET_CONTEXT:"
                )
            )
        ]

        # Add currently selected Databricks table

        if selected_table and selected_table != SAMPLE_DATASET_LABEL:

            dataset_context = SystemMessage(
                content=f"ACTIVE_DATASET_CONTEXT: {selected_table}"
            )

            conversation_messages.append(dataset_context)

        # Add user message

        conversation_messages.append(
            HumanMessage(content=user_input)
        )

        with st.chat_message("assistant"):

            with st.spinner(
                "NEXUS AI is analyzing your request..."
            ):

                response = graph.invoke({
                    "messages": conversation_messages
                })

            messages = response.get("messages", [])

            # Get final AI response

            assistant_response = ""

            for message in reversed(messages):

                if isinstance(message, AIMessage):

                    if message.content:
                        assistant_response = message.content
                        break

            if not assistant_response:

                assistant_response = (
                    "The agent completed the request "
                    "but did not return a text response."
                )

            st.markdown(assistant_response)

            # Find tool output for charts

            chart_data = None

            for message in reversed(messages):

                if getattr(message, "type", "") == "tool":

                    parsed_data = parse_tool_output(
                        message.content
                    )

                    if parsed_data is not None:

                        generated_charts = create_chart_specs(
                            parsed_data
                        )

                        if generated_charts:

                            chart_data = parsed_data
                            break

            if chart_data is not None:

                display_charts(chart_data)

        # Save conversation

        st.session_state.langchain_messages = messages

        st.session_state.chat_history.append({
            "role": "assistant",
            "content": assistant_response,
            "chart_data": chart_data
        })

    except Exception as error:

        st.session_state.langchain_messages = previous_messages

        error_message = (
            "An error occurred while processing your request:\n\n"
            f"`{str(error)}`"
        )

        with st.chat_message("assistant"):
            st.error(error_message)

        st.session_state.chat_history.append({
            "role": "assistant",
            "content": error_message
        })


# ============================================================
# 15. FOOTER
# ============================================================

st.markdown("""
<div style="
    text-align:center;
    padding:25px 0 10px 0;
    color:#94A3B8;
    font-size:10px;
    letter-spacing:2px;
">
    ◈ NEXUS AI · DATA QUALITY CONTROL CENTER
    <br>
    POWERED BY DATABRICKS
</div>
""", unsafe_allow_html=True)
