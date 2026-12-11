
import streamlit as st
import pandas as pd
import plotly.express as px
from pymongo import MongoClient

# -----------------------------
# 1. Page Configuration
# -----------------------------

st.set_page_config(
    page_title="UniPulse Dashboard",
    page_icon="🎓",
    layout="wide"
)

# -----------------------------
# 2. Connect to MongoDB
# -----------------------------

client = MongoClient("mongodb://localhost:27018")

db = client["unipulse"]

window_collection = db["window_stats"]
daily_collection = db["course_daily"]

# -----------------------------
# 3. Read Data from MongoDB
# -----------------------------

window_data = list(window_collection.find())
daily_data = list(daily_collection.find())

# Convert MongoDB data into Pandas DataFrames

window_df = pd.DataFrame(window_data)
daily_df = pd.DataFrame(daily_data)

# Convert MongoDB ObjectId to string

if not window_df.empty:
    window_df["_id"] = window_df["_id"].astype(str)

if not daily_df.empty:
    daily_df["_id"] = daily_df["_id"].astype(str)

# -----------------------------
# 4. Dashboard Title
# -----------------------------

st.title("🎓 UniPulse - University Student Activity Analytics")

st.markdown(
    "Monitor student engagement and course activity "
    "through interactive analytics."
)

# -----------------------------
# 5. Check Data Availability
# -----------------------------

if window_df.empty or daily_df.empty:

    st.warning(
        "No data found in MongoDB. "
        "Please check your collections."
    )

else:

    st.success("Connected to MongoDB successfully!")

    # -----------------------------
    # 6. Course Filter
    # -----------------------------

    st.subheader("Course Selection")

    courses = sorted(daily_df["course_id"].unique())

    selected_course = st.selectbox(
        "Select Course",
        ["All Courses"] + courses
    )

    # Filter data based on selected course

    if selected_course == "All Courses":

        filtered_daily = daily_df
        filtered_window = window_df

    else:

        filtered_daily = daily_df[
            daily_df["course_id"] == selected_course
            ]

        filtered_window = window_df[
            window_df["course_id"] == selected_course
            ]

    # -----------------------------
    # 7. Calculate Key Metrics
    # -----------------------------

    total_clicks = filtered_daily["total_clicks"].sum()

    total_courses = filtered_daily["course_id"].nunique()

    avg_daily_clicks = filtered_daily["total_clicks"].mean()

    if not filtered_window.empty:
        active_students = filtered_window[
            "approx_distinct_students"
        ].max()
    else:
        active_students = 0

    # -----------------------------
    # 8. Display KPI Cards
    # -----------------------------

    st.subheader("📊 Key Performance Indicators")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Total Clicks",
        f"{total_clicks:,.0f}"
    )

    col2.metric(
        "Active Students (HLL)",
        f"{active_students:,.0f}"
    )

    col3.metric(
        "Total Courses",
        total_courses
    )

    col4.metric(
        "Avg Daily Clicks",
        f"{avg_daily_clicks:,.0f}"
    )


    # -----------------------------
    # 9. Weekly Engagement Trend
    # -----------------------------

    st.subheader("📈 Weekly Engagement Trend")

    # Group daily clicks into 7-day weeks
    weekly_data = filtered_daily.copy()

    weekly_data["week"] = (weekly_data["day"] // 7)

    weekly_data = weekly_data.groupby(
        ["course_id", "week"]
    )["total_clicks"].sum().reset_index()

    # Create weekly trend chart
    weekly_chart = px.line(
        weekly_data,
        x="week",
        y="total_clicks",
        color="course_id",
        markers=True,
        title="Weekly Clicks Over Time",
        labels={
            "week": "Week",
            "total_clicks": "Total Clicks",
            "course_id": "Course"
        }
    )

    st.plotly_chart(
        weekly_chart,
        use_container_width=True
    )

    # -----------------------------
    # 10. Course Activity Comparison
    # -----------------------------

    st.subheader("📊 Course Activity Comparison")

    course_activity = daily_df.groupby(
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



    # -----------------------------
    # 11. Active Students Over Time
    # -----------------------------

    st.subheader("👥 Active Students Over Time")

    if not filtered_window.empty:

        # Create a copy of window data
        student_activity = filtered_window.copy()

        # Convert window_start to datetime
        student_activity["window_start"] = pd.to_datetime(
            student_activity["window_start"]
        )

        # Sort data by time
        student_activity = student_activity.sort_values(
            "window_start"
        )

        # Create line chart
        students_chart = px.line(
            student_activity,
            x="window_start",
            y="approx_distinct_students",
            color="course_id",
            markers=True,
            hover_data=["total_clicks"],
            title="Estimated Unique Students per Time Window",
            labels={
                "window_start": "Window Start",
                "approx_distinct_students": "Estimated Active Students",
                "course_id": "Course",
                "total_clicks": "Total Clicks"
            }
        )

        st.plotly_chart(
            students_chart,
            use_container_width=True
        )

    else:
        st.info("No window statistics available for this course.")


    # -----------------------------
    # 9. Data Preview
    # -----------------------------

    st.subheader("Data Preview")

    st.write("Window Statistics")

    st.dataframe(
        filtered_window.head(),
        use_container_width=True
    )

    st.write("Daily Course Statistics")

    st.dataframe(
        filtered_daily.head(),
        use_container_width=True
    )

# -----------------------------
# 10. Close MongoDB Connection
# -----------------------------

client.close()
