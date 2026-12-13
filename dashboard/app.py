import os
import time

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(
    page_title="Real-Time Orders Dashboard",
    layout="wide",
)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "orders_db"),
    "user": os.getenv("POSTGRES_USER", "spark_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "spark_password"),
}


def load_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    with psycopg2.connect(**DB_CONFIG) as conn:
        orders_df = pd.read_sql(
            """
            SELECT window_start, window_end, total_orders, total_revenue, updated_at
            FROM orders_per_minute
            ORDER BY window_start DESC
            LIMIT 60;
            """,
            conn,
        )
        cat_df = pd.read_sql(
            """
            SELECT category,
                   SUM(order_count) AS total_orders,
                   ROUND(SUM(total_revenue)::numeric, 2) AS total_revenue
            FROM revenue_by_category
            GROUP BY category
            ORDER BY total_revenue DESC;
            """,
            conn,
        )
    return orders_df, cat_df


st.title("Real-Time Orders Pipeline (Kafka + Spark Streaming + PostgreSQL)")

refresh_rate = st.sidebar.slider("Auto-refresh (secondes)", min_value=2, max_value=30, value=5)

try:
    orders_df, cat_df = load_data()

    if orders_df.empty:
        st.info("En attente des données de Spark...")
    else:
        total_orders = int(orders_df["total_orders"].sum())
        total_revenue = float(orders_df["total_revenue"].sum())
        latest_window_orders = int(orders_df.iloc[0]["total_orders"])

        col1, col2, col3 = st.columns(3)
        col1.metric("Total Commandes (60 dernières min)", f"{total_orders:,}")
        col2.metric("Revenu Total (60 dernières min)", f"${total_revenue:,.2f}")
        col3.metric("Commandes (Dernière fenêtre)", f"{latest_window_orders:,}")

        chart_col1, chart_col2 = st.columns(2)

        with chart_col1:
            st.subheader("Commandes par minute")
            plot_df = orders_df.sort_values("window_start").set_index("window_start")
            st.line_chart(plot_df["total_orders"])

        with chart_col2:
            st.subheader("Revenu par catégorie")
            if not cat_df.empty:
                st.bar_chart(cat_df.set_index("category")["total_revenue"])

        st.subheader("Dernières fenêtres de 1 minute")
        st.dataframe(orders_df.head(15), use_container_width=True)

except Exception as exc:
    st.error(f"Erreur de connexion à PostgreSQL : {exc}")

time.sleep(refresh_rate)
st.rerun()