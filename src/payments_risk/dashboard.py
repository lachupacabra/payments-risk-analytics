"""Streamlit risk-operations dashboard backed only by governed dbt marts."""

from __future__ import annotations

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

from payments_risk.config import PipelineSettings
from payments_risk.monitoring import health_report

st.set_page_config(
    page_title="Payments Risk Command Center",
    page_icon="◼",
    layout="wide",
    initial_sidebar_state="expanded",
)
st.markdown(
    """
    <style>
      .block-container {padding-top: 3.2rem; max-width: 1500px;}
      [data-testid="stMetric"] {background: #111827; border: 1px solid #273449;
        padding: 1rem; border-radius: .75rem;}
      [data-testid="stMetricLabel"] {color: #9CA3AF;}
      [data-testid="stMetricValue"] {color: #F8FAFC;}
      .risk-eyebrow {color:#22D3A6; text-transform:uppercase; letter-spacing:.12em;
        font-weight:700; font-size:.78rem; line-height:1.5; padding-top:.25rem;}
      .risk-subtitle {color:#94A3B8; margin-top:-.7rem;}
    </style>
    """,
    unsafe_allow_html=True,
)

settings = PipelineSettings()
st.sidebar.markdown("### ◼ Risk Analytics")
st.sidebar.caption("Synthetic PaySim portfolio environment")
st.sidebar.code("uv run risk-pipeline run --mode demo", language="bash")

st.markdown('<p class="risk-eyebrow">Risk Product Data Engineering</p>', unsafe_allow_html=True)
st.title("Payments Risk Command Center")
st.markdown(
    '<p class="risk-subtitle">Transaction controls, customer exposure, model outcomes, and data health.</p>',
    unsafe_allow_html=True,
)

if not settings.warehouse_path.exists():
    st.info("Build the warehouse first with `uv run risk-pipeline run --mode demo`.")
    st.stop()


@st.cache_data(ttl=60)
def query(sql: str) -> pd.DataFrame:
    with duckdb.connect(str(settings.warehouse_path), read_only=True) as connection:
        return connection.execute(sql).fetchdf()


try:
    daily = query("SELECT * FROM gold.mart_daily_risk_performance ORDER BY event_date")
    rules = query("SELECT * FROM gold.mart_daily_rule_performance ORDER BY alert_date, rule_code")
    customers = query(
        """
        SELECT customer_key, customer_type, transaction_count, customer_exposure,
               fraud_transaction_count, alert_transaction_count,
               max_transaction_risk_score, risk_tier
        FROM gold.mart_customer_risk_profile
        ORDER BY max_transaction_risk_score DESC, customer_exposure DESC
        LIMIT 100
        """
    )
except duckdb.CatalogException:
    st.warning(
        "The DuckDB file exists, but gold marts are not built. Run the pipeline command again."
    )
    st.stop()

totals = daily.sum(numeric_only=True)
precision_denominator = totals.get("true_positive_count", 0) + totals.get("false_positive_count", 0)
recall_denominator = totals.get("true_positive_count", 0) + totals.get("false_negative_count", 0)
precision = (
    totals.get("true_positive_count", 0) / precision_denominator if precision_denominator else 0
)
recall = totals.get("true_positive_count", 0) / recall_denominator if recall_denominator else 0


def compact_currency(value: float) -> str:
    if abs(value) >= 1_000_000_000:
        return f"${value / 1_000_000_000:.1f}B"
    if abs(value) >= 1_000_000:
        return f"${value / 1_000_000:.1f}M"
    if abs(value) >= 1_000:
        return f"${value / 1_000:.1f}K"
    return f"${value:,.0f}"


metric_columns = st.columns(5)
metric_columns[0].metric("Transactions", f"{int(totals.get('transaction_count', 0)):,}")
metric_columns[1].metric("Gross volume", compact_currency(totals.get("gross_payment_volume", 0)))
metric_columns[2].metric("Fraud loss", compact_currency(totals.get("fraud_loss", 0)))
metric_columns[3].metric("Alert precision", f"{precision:.1%}")
metric_columns[4].metric("Fraud recall", f"{recall:.1%}")

overview_tab, controls_tab, customers_tab, health_tab = st.tabs(
    ["Portfolio overview", "Control performance", "Customer exposure", "Data health"]
)

with overview_tab:
    left, right = st.columns([1.6, 1])
    with left:
        fig = px.line(
            daily,
            x="event_date",
            y=["transaction_count", "alert_transaction_count", "fraud_transaction_count"],
            title="Transaction, alert, and fraud volume",
            color_discrete_sequence=["#60A5FA", "#FBBF24", "#F87171"],
        )
        fig.update_layout(legend_title_text="Series", hovermode="x unified")
        st.plotly_chart(fig, width="stretch")
    with right:
        rate_frame = daily.melt(
            id_vars=["event_date"], value_vars=["fraud_rate", "alert_rate"], var_name="metric"
        )
        fig = px.area(
            rate_frame,
            x="event_date",
            y="value",
            color="metric",
            title="Daily fraud and alert rates",
            color_discrete_sequence=["#F87171", "#22D3A6"],
        )
        fig.update_yaxes(tickformat=".1%")
        st.plotly_chart(fig, width="stretch")

with controls_tab:
    rule_summary = rules.groupby("rule_code", as_index=False).agg(
        alert_count=("alert_count", "sum"), true_positives=("true_positive_count", "sum")
    )
    rule_summary["precision"] = rule_summary["true_positives"] / rule_summary["alert_count"]
    left, right = st.columns(2)
    left.plotly_chart(
        px.bar(
            rule_summary,
            x="rule_code",
            y="alert_count",
            color="precision",
            color_continuous_scale="Teal",
            title="Alerts and precision by transparent control",
        ),
        width="stretch",
    )
    right.plotly_chart(
        px.line(
            rules,
            x="alert_date",
            y="precision",
            color="rule_code",
            title="Daily precision trend",
        ),
        width="stretch",
    )
    st.dataframe(rule_summary, width="stretch", hide_index=True)

with customers_tab:
    left, right = st.columns([1.3, 1])
    left.plotly_chart(
        px.scatter(
            customers,
            x="transaction_count",
            y="customer_exposure",
            size="alert_transaction_count",
            color="risk_tier",
            hover_data=["customer_key", "customer_type"],
            color_discrete_map={"low": "#60A5FA", "medium": "#FBBF24", "high": "#F87171"},
            title="Pseudonymous customer exposure",
            log_y=True,
        ),
        width="stretch",
    )
    right.plotly_chart(
        px.histogram(
            customers,
            x="risk_tier",
            color="customer_type",
            title="Top customer profiles by tier and type",
        ),
        width="stretch",
    )
    st.dataframe(customers.head(25), width="stretch", hide_index=True)

with health_tab:
    health = health_report(settings)
    status_color = "green" if health.get("status") == "healthy" else "orange"
    st.markdown(f"Pipeline status: :{status_color}[**{health.get('status', 'unknown').upper()}**]")
    left, middle, right = st.columns(3)
    left.metric("dbt models", health.get("models", 0))
    middle.metric("dbt tests", health.get("tests", 0))
    right.metric("Bronze partitions", health.get("partitions", 0))
    st.json(health)
    st.caption(
        "Operational history is persisted in `ops.pipeline_runs`, `ops.dbt_results`, and "
        "`ops.ingestion_runs`; dbt tests are also visible as Dagster asset checks."
    )
