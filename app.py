
import streamlit as st
import plotly.graph_objects as go
import json
import ast
import html

from langchain_core.messages import (
    HumanMessage,
    AIMessage,
    SystemMessage
)

from agent.graph import graph
from pipeline.data_query import get_schema_tables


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
# 2. FUTURISTIC DARK THEME
# ============================================================

st.markdown("""
<style>

.stApp {
    background:
        radial-gradient(circle at 10% 10%, #10243b 0%, transparent 35%),
        radial-gradient(circle at 90% 20%, #082f49 0%, transparent 30%),
        linear-gradient(135deg, #020617, #080f1e 55%, #020617) !important;
    color: #F8FAFC !important;
}

.stApp,
.stApp p,
.stApp span,
.stApp label,
.stApp li,
.stApp .stMarkdown,
.stApp [data-testid="stCaptionContainer"] {
    color: #E2E8F0 !important;
}

.stApp h1,
.stApp h2,
.stApp h3,
.stApp h4 {
    color: #F8FAFC !important;
    font-weight: 700;
}

/* SIDEBAR */

[data-testid="stSidebar"] {
    background: linear-gradient(180deg, #071426, #020617) !important;
    border-right: 1px solid rgba(34,211,238,0.25);
}

[data-testid="stSidebar"] p,
[data-testid="stSidebar"] span,
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] h1,
[data-testid="stSidebar"] h2,
[data-testid="stSidebar"] h3 {
    color: #F1F5F9 !important;
}

[data-testid="stSidebar"] [data-testid="stCaptionContainer"] {
    color: #CBD5E1 !important;
}

/* CHAT */

div[data-testid="stChatMessage"] {
    background: rgba(15, 23, 42, 0.85) !important;
    border: 1px solid rgba(34,211,238,0.25);
    border-radius: 14px;
    padding: 14px;
    margin-bottom: 12px;
}

div[data-testid="stChatMessage"] p {
    color: #F1F5F9 !important;
}

/* CHAT INPUT */

[data-testid="stChatInput"] textarea {
    color: #F8FAFC !important;
    background: #0F172A !important;
    caret-color: #22D3EE;
}

[data-testid="stChatInput"] textarea::placeholder {
    color: #94A3B8 !important;
    opacity: 1;
}

/* BUTTONS */

.stButton > button {
    background: linear-gradient(135deg, #0891B2, #2563EB) !important;
    color: #FFFFFF !important;
    border: 1px solid #22D3EE;
    border-radius: 9px;
    font-weight: 600;
    transition: 0.2s ease;
}

.stButton > button:hover {
    border-color: #67E8F9;
    box-shadow: 0 0 15px rgba(34,211,238,0.35);
    color: #FFFFFF !important;
}

/* SELECTBOX */

.stSelectbox label {
    color: #F1F5F9 !important;
}

.stSelectbox div[data-baseweb="select"] {
    background: #0F172A !important;
}

.stSelectbox div[data-baseweb="select"] * {
    color: #F8FAFC !important;
}

/* INPUT FIELDS */

.stTextInput input,
.stTextArea textarea {
    background: #0F172A !important;
    color: #F8FAFC !important;
    border: 1px solid rgba(34,211,238,0.4);
}

.stTextInput input::placeholder,
.stTextArea textarea::placeholder {
    color: #94A3B8 !important;
    opacity: 1;
}

/* METRICS */

[data-testid="stMetric"] {
    background: rgba(15,23,42,0.85);
    border: 1px solid rgba(34,211,238,0.25);
    border-radius: 12px;
    padding: 14px;
}

[data-testid="stMetricLabel"] {
    color: #CBD5E1 !important;
}

[data-testid="stMetricValue"] {
    color: #F8FAFC !important;
}

/* DIVIDERS */

hr {
    border-color: rgba(34,211,238,0.3) !important;
}

/* HIDE STREAMLIT ELEMENTS */

footer {
    visibility: hidden;
}

#MainMenu {
    visibility: hidden;
}

/* NEXUS HEADER */

.nexus-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 20px;
    padding: 23px 26px;
    margin-bottom: 24px;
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
    color: #22D3EE !important;
    font-size: 32px;
    box-shadow: 0 0 18px rgba(34,211,238,0.3);
}

.nexus-name {
    font-size: 29px;
    font-weight: 850;
    letter-spacing: 2px;
    color: #F8FAFC !important;
}

.nexus-subtitle {
    margin-top: 4px;
    font-size: 10px;
    letter-spacing: 2px;
    color: #22D3EE !important;
}

.nexus-description {
    margin-top: 7px;
    font-size: 11px;
    color: #CBD5E1 !important;
    letter-spacing: 1px;
}

.nexus-status {
    text-align: right;
    padding: 11px 15px;
    background: rgba(6,78,59,0.35);
    border: 1px solid rgba(52,211,153,0.4);
    border-radius: 10px;
    min-width: 170px;
}

.nexus-status-title {
    color: #34D399 !important;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 1px;
}

.nexus-status-subtitle {
    color: #CBD5E1 !important;
    font-size: 10px;
    margin-top: 5px;
}

/* RESPONSIVE HEADER */

@media (max-width: 700px) {
    .nexus-header {
        flex-direction: column;
        align-items: flex-start;
    }

    .nexus-status {
        text-align: left;
        width: 100%;
    }

    .nexus-name {
        font-size: 23px;
    }
}

</style>
""", unsafe_allow_html=True)


# ============================================================
# 3. SESSION STATE
# ============================================================

if "chat_history" not in st.session_state:
    st.session_state.chat_history = []

if "langchain_messages" not in st.session_state:
    st.session_state.langchain_messages = []

if "table_names" not in st.session_state:
    st.session_state.table_names = []

if "selected_table" not in st.session_state:
    st.session_state.selected_table = None


# ============================================================
# 4. TABLE NAME EXTRACTION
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

        if (
            st.session_state.selected_table
            not in st.session_state.table_names
        ):

            st.session_state.selected_table = (
                st.session_state.table_names[0]
                if st.session_state.table_names
                else None
            )

    except Exception as error:

        st.session_state.table_names = []
        st.session_state.selected_table = None

        st.error(f"Unable to load Databricks tables: {error}")


# ============================================================
# 5. SIDEBAR
# ============================================================

with st.sidebar:

    st.markdown("""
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
            box-shadow:0 0 15px rgba(34,211,238,0.2);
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
    """, unsafe_allow_html=True)

    st.divider()

    st.markdown("### ◈ DATA EXPLORER")

    if not st.session_state.table_names:
        refresh_tables()

    if st.button("⟳ Refresh Tables", use_container_width=True):
        refresh_tables()
        st.rerun()

    selected_table = None

    if st.session_state.table_names:

        if (
            st.session_state.selected_table
            not in st.session_state.table_names
        ):
            st.session_state.selected_table = (
                st.session_state.table_names[0]
            )

        selected_table = st.selectbox(
            "Available Databricks Tables",
            options=st.session_state.table_names,
            key="selected_table"
        )

        st.markdown(f"""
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
        """, unsafe_allow_html=True)

        st.caption(
            f"{len(st.session_state.table_names)} tables available"
        )

    else:
        st.warning("No Databricks tables found.")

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
            f"<span style='color:#22D3EE;'>●</span> {html.escape(operation)}</div>",
            unsafe_allow_html=True
        )

    st.divider()

    st.markdown("### ◈ SYSTEM STATUS")

    st.markdown("""
    <div style="
        background:rgba(6,78,59,0.35);
        border:1px solid rgba(52,211,153,0.4);
        padding:10px;
        border-radius:9px;
        font-size:12px;
        color:#F1F5F9;
    ">
        <span style="color:#34D399;">●</span>
        AI Assistant Interface Active
    </div>
    """, unsafe_allow_html=True)

    st.divider()

    if st.button("⌫ Clear Conversation", use_container_width=True):

        st.session_state.chat_history = []
        st.session_state.langchain_messages = []

        st.rerun()

    st.markdown("""
    <div style="
        text-align:center;
        color:#94A3B8;
        font-size:10px;
        padding-top:20px;
        letter-spacing:1px;
    ">
        NEXUS AI · DATA INTELLIGENCE
        <br>
        POWERED BY DATABRICKS
    </div>
    """, unsafe_allow_html=True)


# ============================================================
# 6. NEXUS AI MAIN HEADER
# ============================================================

# IMPORTANT: Use st.html() to render the header as HTML.
# Do not use st.write() or st.text() for this HTML.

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

st.divider()


# ============================================================
# 7. CHART DATA HELPERS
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

            result = find_dict_with_keys(value, required_keys)

            if result is not None:
                return result

    elif isinstance(data, list):

        for item in data:

            result = find_dict_with_keys(item, required_keys)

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

            result = find_number(value, possible_keys)

            if result is not None:
                return result

    elif isinstance(data, list):

        for item in data:

            result = find_number(item, possible_keys)

            if result is not None:
                return result

    return None


# ============================================================
# 8. AUTOMATIC CHART GENERATION
# ============================================================

def create_chart_specs(data):

    charts = []

    if not isinstance(data, (dict, list)):
        return charts

    # NULL VALUE CHART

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
                    "values": list(numeric_values.values()),
                    "type": "bar"
                })

    # AGGREGATION VALIDATION CHART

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

        labels = [
            "Matched",
            "Count Mismatches",
            "Missing in Gold",
            "Extra in Gold"
        ]

        values = [
            summary.get("matched", 0),
            summary.get("count_mismatches", 0),
            summary.get("missing_in_gold", 0),
            summary.get("extra_in_gold", 0)
        ]

        charts.append({
            "title": "Aggregation Validation Results",
            "labels": labels,
            "values": values,
            "type": "bar"
        })

    # SNAPSHOT RECORD COUNT CHART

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
                    "values": [count1, count2],
                    "type": "bar"
                })

    return charts


# ============================================================
# 9. DISPLAY BAR AND PIE CHARTS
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

        # BAR CHART

        with col1:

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
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(15,23,42,0.85)",
                font=dict(color="#F1F5F9"),
                xaxis=dict(
                    title="Category",
                    color="#E2E8F0",
                    gridcolor="rgba(148,163,184,0.15)"
                ),
                yaxis=dict(
                    title="Count",
                    color="#E2E8F0",
                    gridcolor="rgba(148,163,184,0.15)"
                ),
                margin=dict(l=15, r=15, t=20, b=30),
                height=350
            )

            st.plotly_chart(
                bar_fig,
                use_container_width=True,
                key=f"bar_chart_{index}"
            )

        # PIE CHART

        with col2:

            st.markdown("**Pie Chart**")

            pie_data = [
                (label, value)
                for label, value in zip(labels, values)
                if isinstance(value, (int, float)) and value > 0
            ]

            if pie_data:

                pie_labels = [item[0] for item in pie_data]
                pie_values = [item[1] for item in pie_data]

                pie_fig = go.Figure()

                pie_fig.add_trace(
                    go.Pie(
                        labels=pie_labels,
                        values=pie_values,
                        hole=0.35,
                        textinfo="label+percent",
                        textposition="inside",
                        marker=dict(
                            colors=[
                                "#0891b2",
                                "#2563eb",
                                "#06b6d4",
                                "#8b5cf6",
                                "#14b8a6",
                                "#f59e0b"
                            ],
                            line=dict(
                                color="#020617",
                                width=2
                            )
                        )
                    )
                )

                pie_fig.update_layout(
                    paper_bgcolor="rgba(0,0,0,0)",
                    plot_bgcolor="rgba(0,0,0,0)",
                    font=dict(color="#F8FAFC", size=11),
                    showlegend=True,
                    legend=dict(
                        font=dict(color="#E2E8F0")
                    ),
                    margin=dict(l=10, r=10, t=20, b=20),
                    height=350
                )

                st.plotly_chart(
                    pie_fig,
                    use_container_width=True,
                    key=f"pie_chart_{index}"
                )

            else:

                st.info(
                    "No positive values available for a pie chart."
                )

        st.divider()


# ============================================================
# 10. CHAT DISPLAY
# ============================================================

for message in st.session_state.chat_history:

    with st.chat_message(message["role"]):

        st.markdown(message["content"])

        if message.get("chart_data") is not None:
            display_charts(message["chart_data"])


# ============================================================
# 11. CHAT INPUT
# ============================================================

user_input = st.chat_input(
    "Ask NEXUS AI about your Databricks data..."
)


# ============================================================
# 12. LANGGRAPH AGENT EXECUTION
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

        # REMOVE OLD ACTIVE DATASET CONTEXT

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

        # ADD SELECTED TABLE CONTEXT

        if selected_table:

            dataset_context = SystemMessage(
                content=f"ACTIVE_DATASET_CONTEXT: {selected_table}"
            )

            conversation_messages.append(dataset_context)

        # ADD USER MESSAGE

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

            # GET FINAL AI RESPONSE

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

            # FIND TOOL OUTPUT FOR CHARTS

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

        # SAVE CONVERSATION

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
# 13. FOOTER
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
