import json
import time
import pandas as pd
import streamlit as st
from swiftfleet import settings as S
from swiftfleet.util import admin_headers, http, read_json

st.set_page_config(page_title="SwiftFleet operations", page_icon="🚲", layout="wide")
st.title("SwiftFleet · Black Friday lab")
st.caption("Fictional Berlin delivery and ride company · simulated sale date 27 November 2026 · EUR")


@st.fragment(run_every="4s")
def live():
    try:
        code, status = http(S.API + "/status", timeout=3)
        if code != 200:
            raise RuntimeError(f"HTTP {code}")
    except Exception as exc:
        st.error(f"API unavailable: {exc}. Start python run.py api.")
        return
    a, b, c, d = st.columns(4)
    a.metric("Pending orders", status["pending"])
    b.metric("Completed (persisted)", status["counts"].get("completed", 0))
    c.metric("Oldest pending", f"{status['oldest_pending_seconds']:.1f} s")
    d.metric("API process memory", f"{status['rss_bytes']/1024**2:.0f} MB")
    st.caption(f"Transport: {status['transport']} · Workers: {status['controls']['workers']} · "
               f"HTTP p95: {status['api_p95_seconds']*1000:.1f} ms · "
               f"Dispatch p95: {status['dispatch_p95_seconds']:.1f} s · Kafka lag: {status['kafka_lag']}")
    history = st.session_state.setdefault("history", [])
    history.append({"time": pd.Timestamp.now(tz="UTC"), "pending": status["pending"],
                    "outbox": status["unpublished"], "oldest_seconds": status["oldest_pending_seconds"]})
    st.session_state.history = history[-150:]
    ops, models, incidents, controls, deals = st.tabs(["Operations", "ML and capacity", "Incidents", "Demo controls", "Nearby offers"])
    with ops:
        st.line_chart(pd.DataFrame(history[-150:]).set_index("time"))
        st.caption("Recent samples in this browser session; Prometheus retains server metrics independently.")
        st.dataframe(pd.DataFrame(status["recent_orders"]), use_container_width=True)
        st.write("Order-intake HTTP responses since API start", status["requests"])
        if not status["kafka_healthy"]:
            st.warning("Kafka is unavailable. Orders remain buffered until the bounded queue is full.")
        if status["last_error"]:
            st.caption("Last runtime error (historical): " + status["last_error"])
    with models:
        st.write("Latest pipeline", status["pipeline"])
        st.write("Serving ETA model", status["eta_model"] or "Baseline; train and pass the validation gate to deploy a model.")
        for name in ("forecast", "eta"):
            report = read_json(S.REPORTS / f"{name}.json")
            if report:
                st.subheader(f"{name.capitalize()} evaluation")
                st.dataframe(pd.DataFrame({"validation": report["validation"], "test": report["test"],
                                           "baseline_test": report["baseline_test"]}).T)
                st.caption("Forecast MAE is orders per zone/service/hour. ETA MAE is minutes. WAPE is a fraction.")
                importance = pd.read_csv(S.REPORTS / f"{name}_importance.csv")
                st.bar_chart(importance.set_index("feature")["mae_increase"])
        forecast_path = S.REPORTS / "forecast_holdout.csv"
        if forecast_path.exists():
            frame = pd.read_csv(forecast_path)
            frame["timestamp"] = pd.to_datetime(frame.timestamp)
            st.write("One-hour-ahead holdout demand: sum over zones and services")
            st.line_chart(frame.groupby("timestamp")[["actual", "prediction", "baseline"]].sum())
        plan = S.REPORTS / "capacity_plan.csv"
        if plan.exists():
            frame = pd.read_csv(plan)
            st.write("Advance capacity plan (recursive, estimated weather, no target-day demand)")
            st.dataframe(frame, use_container_width=True)
        pca = S.REPORTS / "pca.csv"
        if pca.exists():
            st.write("PCA projection; dimension reduction for exploration")
            st.scatter_chart(pd.read_csv(pca), x="pc1", y="pc2", color="service")
            st.write(read_json(S.REPORTS / "pca.json"))
    with incidents:
        assistant = status["assistant"]
        st.write("Assistant", assistant)
        if assistant:
            st.caption(f"Last checked {time.time()-assistant.get('checked_at',0):.0f} seconds ago")
        _, tickets = http(S.API + "/tickets")
        for ticket in tickets:
            with st.expander(f"{ticket['state'].upper()} · {ticket['category']} · {ticket['id']}"):
                body = ticket["body"]
                st.json(body["evidence"])
                st.markdown(body["runbook"]["text"])
                if body.get("llm_explanation"):
                    st.write("Optional LLM explanation (unverified):", body["llm_explanation"])
        st.write("Control audit trail")
        st.json(http(S.API + "/audit")[1], expanded=False)
    with controls:
        st.caption("Changes affect only this local simulator. Automatic control is separately enabled with assistant --auto.")
        cfg = status["controls"]
        with st.form("controls"):
            workers = st.slider("Active workers", 1, 4, cfg["workers"])
            delay = st.slider("Simulated dispatch work per order (milliseconds)", 20, 3000, cfg["worker_delay_ms"])
            rate = st.slider("Admission rate (orders/sec)", 5, 60, cfg["rate_limit_rps"])
            paused = st.checkbox("Pause dispatch workers", cfg["paused"])
            if st.form_submit_button("Apply local controls"):
                code, result = http(S.API + "/control", {"workers": workers, "worker_delay_ms": delay,
                                                         "rate_limit_rps": rate, "paused": paused}, admin_headers())
                st.success("Applied") if code == 200 else st.error(str(result))
    with deals:
        offer = http(S.API + "/deals")[1]
        st.write(f"Ride discount: {offer['ride_discount_pct']}% · Merchant radius: 5 km around Mitte")
        for merchant in offer["merchants"]:
            st.write(f"**{merchant['name']}** · {merchant['distance_km']} km · {merchant['sale_discount_pct']}% menu discount when sale enabled")
            st.dataframe(pd.DataFrame(merchant["menus"]), hide_index=True)


live()
