# dashboard.py - statistika prodaje iz baze
# Pokretanje: streamlit run dashboard.py
import json

import pandas as pd
import streamlit as st

from database import connect

db = connect()
orders = pd.read_sql("SELECT order_id, customer, total, status, timestamp FROM orders", db)
created = db.execute("""
    SELECT e.payload FROM events e JOIN orders o ON o.order_id = e.order_id
    WHERE e.event_type = 'ORDER_CREATED' AND o.status = 'CONFIRMED'
""").fetchall()
db.close()

st.title("Velura - pregled prodaje")
st.button("Osvezi")

if orders.empty:
    st.info("Jos nema porudzbina.")
    st.stop()

confirmed = orders[orders["status"] == "CONFIRMED"]
a, b, c, d = st.columns(4)
a.metric("Porudzbine", len(orders))
b.metric("Potvrdjene", len(confirmed))
c.metric("Otkazane", int((orders["status"] == "CANCELLED").sum()))
d.metric("Prihod (RSD)", f"{confirmed['total'].sum():,.0f}")

st.subheader("Porudzbine po statusu")
st.bar_chart(orders["status"].value_counts())

items = pd.DataFrame([i for (payload,) in created for i in json.loads(payload)["payload"]["items"]])
if not items.empty:
    st.subheader("Prodati komadi po proizvodu")
    st.bar_chart(items.groupby("product")["quantity"].sum())

st.subheader("Poslednje porudzbine")
st.dataframe(orders.sort_values("timestamp", ascending=False).head(20), hide_index=True)
