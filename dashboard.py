
import streamlit as st
import pandas as pd
import plotly.express as px
from pymongo import MongoClient

# 1. Page Configuration

st.set_page_config(
    page_title="UniPulse Dashboard",
    page_icon="🎓",
    layout="wide"
)

# 2. Connect to MongoDB

client = MongoClient("mongodb://localhost:27018")

db = client["unipulse"]
window_collection = db["window_stats"]

# 3. Read Real Streaming Data

window_data = list(window_collection.find())

window_df = pd.DataFrame(window_data)

if not window_df.empty:
    window_df["_id"] = window_df["_id"].astype(str)

# 4. Dashboard Title

st.title("🎓 UniPulse - University Student Activity Analytics")

st.markdown(
    "Monitor student engagement and course activity "
    "using real-time streaming analytics."
)

# 5. Check Data Availability

if window_df.empty:

    st.warning(
        "No streaming data found in MongoDB. "
        "Please check the Spark Streaming application."
    )

else:

    st.success("Connected to MongoDB successfully!")

    # Convert window_start to datetime

    window_df["window_start"] = pd.to_datetime(
        window_df["window_start"]
    )

    window_df["window_end"] = pd.to_datetime(
        window_df["window_end"]
    )

    # 6. Course Filter

    st.subheader("Course Selection")

    courses = sorted(window_df["course_id"].unique())

    selected_course = st.selectbox(
        "Select Course",
        ["All Courses"] + courses
    )

    if selected_course == "All Courses":

        filtered_df = window_df.copy()

    else:

        filtered_df = window_df[
            window_df["course_id"] == selected_course
            ].copy()

    # Sort data by time

    filtered_df = filtered_df.sort_values("window_start")

    # 7. Calculate Key Metrics

    total_clicks = filtered_df["total_clicks"].sum()

    total_events = filtered_df["event_count"].sum()

    total_courses = filtered_df["course_id"].nunique()

    peak_active_students = filtered_df[
        "unique_students_hll"
    ].max()

    # 8. Display KPI Cards

    st.subheader("📊 Key Performance Indicators")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Total Clicks",
        f"{total_clicks:,.0f}"
    )

    col2.metric(
        "Total Events",
        f"{total_events:,.0f}"
    )

    col3.metric(
        "Courses Monitored",
        total_courses
    )

    col4.metric(
        "Peak Active Students (HLL)",
        f"{peak_active_students:,.0f}"
    )

    # 9. Clicks Over Time

    st.subheader("📈 Clicks Over Time")

    clicks_chart = px.line(
        filtered_df,
        x="window_start",
        y="total_clicks",
        color="course_id",
        markers=True,
        hover_data=["window_end", "event_count"],
        title="Total Clicks per Time Window",
        labels={
            "window_start": "Window Start",
            "total_clicks": "Total Clicks",
            "course_id": "Course",
            "event_count": "Number of Events"
        }
    )

    st.plotly_chart(
        clicks_chart,
        use_container_width=True
    )

    # 10. Active Students Over Time

    st.subheader("👥 Active Students Over Time")

    students_chart = px.line(
        filtered_df,
        x="window_start",
        y="unique_students_hll",
        color="course_id",
        markers=True,
        hover_data=["total_clicks"],
        title="Estimated Unique Active Students per Window",
        labels={
            "window_start": "Window Start",
            "unique_students_hll": "Estimated Active Students",
            "course_id": "Course",
            "total_clicks": "Total Clicks"
        }
    )

    st.plotly_chart(
        students_chart,
        use_container_width=True
    )

    # 11. Course Activity Comparison

    st.subheader("📊 Course Activity Comparison")

    course_activity = window_df.groupby(
        "course_id"
    )["total_clicks"].sum().reset_index()

    course_activity = course_activity.sort_values(
        by="total_clicks",
        ascending=False
    )

    course_chart = px.bar(
        course_activity,
        x="course_id",
        y="total_clicks",
        color="course_id",
        title="Total Clicks by Course",
        labels={
            "course_id": "Course",
            "total_clicks": "Total Clicks"
        }
    )

    st.plotly_chart(
        course_chart,
        use_container_width=True
    )

    # 11b. Declining Courses

    st.subheader("📉 Declining Courses")

    threshold = st.slider("Decline threshold (%)", -50, 0, -30)

    ignore_last = st.slider(
        "Ignore each course's last N windows (course end)", 0, 8, 3
    )

    trend_df = window_df.sort_values(
        ["course_id", "window_start"]
    ).copy()

    trend_df["prev_clicks"] = trend_df.groupby(
        "course_id"
    )["total_clicks"].shift(1)

    trend_df["change_pct"] = (
            (trend_df["total_clicks"] - trend_df["prev_clicks"])
            / trend_df["prev_clicks"] * 100
    ).round(1)

    trend_df["windows_from_end"] = trend_df.groupby(
        "course_id"
    ).cumcount(ascending=False)

    declining_df = trend_df[
        (trend_df["change_pct"] < threshold)
        & (trend_df["windows_from_end"] >= ignore_last)
        ]

    if trend_df["prev_clicks"].notna().sum() == 0:

        st.info(
            "Not enough windows yet to compare. "
            "At least two windows per course are needed."
        )

    elif declining_df.empty:

        st.success("No course is below the selected threshold.")

    else:

        st.dataframe(
            declining_df[
                ["course_id", "window_start", "total_clicks",
                 "prev_clicks", "change_pct"]
            ].sort_values("change_pct"),
            use_container_width=True

        )
        # 11c. HyperLogLog Accuracy

    st.subheader("🎯 HyperLogLog Accuracy vs Exact Count")

    hll_eval = pd.DataFrame({
        "Method": ["Exact", "HLL rsd=0.1", "HLL rsd=0.05 (chosen)", "HLL rsd=0.01"],
        "Avg error %": [0.0, 7.61, 2.96, 0.41],
        "Max error %": [0.0, 54.82, 15.32, 2.67],
        "Memory per group (bytes)": [15864, 104, 416, 13112],
    })

    st.dataframe(hll_eval, use_container_width=True)

    col_a, col_b = st.columns(2)

    col_a.plotly_chart(
        px.bar(hll_eval, x="Method", y="Avg error %", title="Average error (%)"),
        use_container_width=True
    )

    col_b.plotly_chart(
        px.bar(
            hll_eval, x="Method", y="Memory per group (bytes)",
            title="Memory per group (bytes, log scale)", log_y=True
        ),
        use_container_width=True
    )

    st.caption(
        "Source: HllEvaluation.scala, 879 groups (course + week) "
        "over 9,868,110 records. Exact memory is a lower bound for the largest group."
    )

    # 12. Data Preview

    st.subheader("📋 Data Preview")

    st.write("Streaming Window Statistics")

    st.dataframe(
        filtered_df,
        use_container_width=True
    )

# 13. Close MongoDB Connection

client.close()
