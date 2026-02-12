"""
Netflix Games Analytics Platform - Real-Time Dashboard

Interactive dashboard for monitoring game analytics in real-time

Built with Streamlit for rapid development
In production, Netflix uses custom dashboards with D3.js/React

FEATURES:
- Real-time metrics from streaming pipeline
- Historical trends from batch analytics
- Player segmentation visualization
- Performance monitoring
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
import time
import os


# Page configuration
st.set_page_config(
    page_title="Netflix Games Analytics",
    page_icon="🎮",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 48px;
        font-weight: bold;
        color: #E50914;
        text-align: center;
        margin-bottom: 30px;
    }
    .metric-card {
        background-color: #f0f2f6;
        padding: 20px;
        border-radius: 10px;
        box-shadow: 2px 2px 5px rgba(0,0,0,0.1);
    }
    .section-header {
        font-size: 24px;
        font-weight: bold;
        color: #1f77b4;
        margin-top: 30px;
        margin-bottom: 15px;
    }
</style>
""", unsafe_allow_html=True)


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

@st.cache_data(ttl=30)  # Cache for 30 seconds
def load_realtime_data():
    """Load real-time metrics from streaming output"""
    try:
        # In production, this would query Druid or read from Kafka
        # For demo, we read from parquet files
        import pyarrow.parquet as pq
        
        path = "/opt/spark-output/player_activity"
        if os.path.exists(path):
            df = pd.read_parquet(path)
            return df
        else:
            # Return sample data if no real data exists
            return pd.DataFrame({
                'window_start': [datetime.now() - timedelta(minutes=i*5) for i in range(12)],
                'game_id': ['netflix_adventure_quest'] * 12,
                'active_players': [100 + i*10 for i in range(12)],
                'total_events': [500 + i*50 for i in range(12)],
                'new_sessions': [10 + i for i in range(12)]
            })
    except Exception as e:
        st.sidebar.warning(f"Using sample data: {str(e)}")
        return pd.DataFrame({
            'window_start': [datetime.now() - timedelta(minutes=i*5) for i in range(12)],
            'game_id': ['netflix_adventure_quest'] * 12,
            'active_players': [100 + i*10 for i in range(12)],
            'total_events': [500 + i*50 for i in range(12)],
            'new_sessions': [10 + i for i in range(12)]
        })


@st.cache_data(ttl=300)  # Cache for 5 minutes
def load_batch_analytics(analysis_type):
    """Load batch analytics results"""
    try:
        path = f"/opt/spark-output/analytics/{analysis_type}"
        if os.path.exists(path):
            return pd.read_parquet(path)
        else:
            return None
    except:
        return None


# ============================================================================
# DASHBOARD LAYOUT
# ============================================================================

# Header
st.markdown('<div class="main-header">🎮 Netflix Games Analytics Platform</div>', 
           unsafe_allow_html=True)

# Sidebar
st.sidebar.title("Navigation")
page = st.sidebar.radio("Select View", [
    "📊 Real-Time Monitoring",
    "📈 Historical Trends",
    "👥 Player Segmentation",
    "🎯 Game Performance",
    "⚙️ Spark Architecture"
])

st.sidebar.markdown("---")
st.sidebar.markdown("### System Info")
st.sidebar.info(
    f"**Last Updated:** {datetime.now().strftime('%H:%M:%S')}\n\n"
    f"**Dashboard Mode:** Live\n\n"
    f"**Data Source:** Spark Streaming + Batch"
)

# Auto-refresh toggle
auto_refresh = st.sidebar.checkbox("Auto-refresh (30s)", value=False)
if auto_refresh:
    time.sleep(30)
    st.rerun()


# ============================================================================
# PAGE 1: REAL-TIME MONITORING
# ============================================================================

if page == "📊 Real-Time Monitoring":
    st.markdown('<div class="section-header">Real-Time Player Activity</div>', 
               unsafe_allow_html=True)
    
    # Load real-time data
    df = load_realtime_data()
    
    # Top metrics
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        latest_players = df['active_players'].iloc[-1] if len(df) > 0 else 0
        st.metric(
            label="Active Players Now",
            value=f"{int(latest_players):,}",
            delta=f"+{int(latest_players * 0.05):,}" if latest_players > 0 else "0"
        )
    
    with col2:
        total_events = df['total_events'].sum() if len(df) > 0 else 0
        st.metric(
            label="Events (Last Hour)",
            value=f"{int(total_events):,}",
            delta="+12.5%"
        )
    
    with col3:
        total_sessions = df['new_sessions'].sum() if len(df) > 0 else 0
        st.metric(
            label="New Sessions",
            value=f"{int(total_sessions):,}",
            delta="+5"
        )
    
    with col4:
        avg_events = total_events / latest_players if latest_players > 0 else 0
        st.metric(
            label="Events per Player",
            value=f"{avg_events:.1f}",
            delta="+0.8"
        )
    
    # Time series charts
    st.markdown("### Activity Trends (Last Hour)")
    
    col1, col2 = st.columns(2)
    
    with col1:
        # Active players over time
        fig_players = px.line(
            df,
            x='window_start',
            y='active_players',
            color='game_id',
            title='Active Players Over Time',
            labels={'active_players': 'Players', 'window_start': 'Time'}
        )
        fig_players.update_layout(height=350)
        st.plotly_chart(fig_players, use_container_width=True)
    
    with col2:
        # Events over time
        fig_events = px.area(
            df,
            x='window_start',
            y='total_events',
            color='game_id',
            title='Event Volume Over Time',
            labels={'total_events': 'Events', 'window_start': 'Time'}
        )
        fig_events.update_layout(height=350)
        st.plotly_chart(fig_events, use_container_width=True)
    
    # Game breakdown
    st.markdown("### Per-Game Breakdown")
    
    game_summary = df.groupby('game_id').agg({
        'active_players': 'mean',
        'total_events': 'sum',
        'new_sessions': 'sum'
    }).reset_index()
    
    game_summary.columns = ['Game', 'Avg Players', 'Total Events', 'New Sessions']
    st.dataframe(game_summary, use_container_width=True)


# ============================================================================
# PAGE 2: HISTORICAL TRENDS
# ============================================================================

elif page == "📈 Historical Trends":
    st.markdown('<div class="section-header">Historical Analytics</div>', 
               unsafe_allow_html=True)
    
    # DAU/MAU metrics
    dau_mau_df = load_batch_analytics("dau_mau")
    
    if dau_mau_df is not None and len(dau_mau_df) > 0:
        st.markdown("### DAU/MAU Trends")
        
        fig = make_subplots(
            rows=2, cols=1,
            subplot_titles=('Daily Active Users', 'DAU/MAU Ratio (Stickiness)'),
            vertical_spacing=0.15
        )
        
        for game in dau_mau_df['game_id'].unique():
            game_data = dau_mau_df[dau_mau_df['game_id'] == game]
            
            fig.add_trace(
                go.Scatter(x=game_data['date'], y=game_data['dau'], 
                          name=game, mode='lines+markers'),
                row=1, col=1
            )
            
            fig.add_trace(
                go.Scatter(x=game_data['date'], y=game_data['dau_mau_ratio'], 
                          name=game, mode='lines', showlegend=False),
                row=2, col=1
            )
        
        fig.update_xaxes(title_text="Date", row=2, col=1)
        fig.update_yaxes(title_text="Users", row=1, col=1)
        fig.update_yaxes(title_text="Ratio (%)", row=2, col=1)
        fig.update_layout(height=600)
        
        st.plotly_chart(fig, use_container_width=True)
        
        # Metrics
        col1, col2, col3 = st.columns(3)
        
        latest = dau_mau_df.iloc[-1]
        with col1:
            st.metric("Latest DAU", f"{int(latest['dau']):,}")
        with col2:
            st.metric("30-Day MAU", f"{int(latest['mau_30d']):,}")
        with col3:
            st.metric("Stickiness", f"{latest['dau_mau_ratio']:.1f}%")
    else:
        st.info("📊 Run batch analytics to see historical trends:\n\n`python scripts/batch_analytics.py`")
    
    # Weekly trends
    trends_df = load_batch_analytics("weekly_trends")
    
    if trends_df is not None and len(trends_df) > 0:
        st.markdown("### Week-over-Week Growth")
        
        fig_growth = px.bar(
            trends_df,
            x='week_start',
            y='wow_growth_pct',
            color='game_id',
            title='Week-over-Week User Growth',
            labels={'wow_growth_pct': 'Growth %', 'week_start': 'Week'}
        )
        fig_growth.update_layout(height=400)
        st.plotly_chart(fig_growth, use_container_width=True)


# ============================================================================
# PAGE 3: PLAYER SEGMENTATION
# ============================================================================

elif page == "👥 Player Segmentation":
    st.markdown('<div class="section-header">Player Segmentation Analysis</div>', 
               unsafe_allow_html=True)
    
    segments_df = load_batch_analytics("segment_summary")
    
    if segments_df is not None and len(segments_df) > 0:
        # Segment distribution
        st.markdown("### Engagement Tiers Distribution")
        
        fig_pie = px.sunburst(
            segments_df,
            path=['game_id', 'engagement_tier', 'frequency_tier'],
            values='player_count',
            title='Player Distribution by Engagement and Frequency'
        )
        fig_pie.update_layout(height=500)
        st.plotly_chart(fig_pie, use_container_width=True)
        
        # Segment metrics
        st.markdown("### Segment Performance")
        
        st.dataframe(
            segments_df[[
                'game_id', 'engagement_tier', 'frequency_tier',
                'player_count', 'avg_events_per_player', 'avg_sessions'
            ]].round(2),
            use_container_width=True
        )
        
        # Engagement breakdown
        engagement_summary = segments_df.groupby('engagement_tier').agg({
            'player_count': 'sum',
            'avg_events_per_player': 'mean'
        }).reset_index()
        
        col1, col2 = st.columns(2)
        
        with col1:
            fig_bar = px.bar(
                engagement_summary,
                x='engagement_tier',
                y='player_count',
                title='Players by Engagement Tier',
                color='engagement_tier'
            )
            st.plotly_chart(fig_bar, use_container_width=True)
        
        with col2:
            fig_bar2 = px.bar(
                engagement_summary,
                x='engagement_tier',
                y='avg_events_per_player',
                title='Avg Events per Player by Tier',
                color='engagement_tier'
            )
            st.plotly_chart(fig_bar2, use_container_width=True)
    else:
        st.info("👥 Run player segmentation analysis:\n\n`python scripts/batch_analytics.py --segmentation`")


# ============================================================================
# PAGE 4: GAME PERFORMANCE
# ============================================================================

elif page == "🎯 Game Performance":
    st.markdown('<div class="section-header">Game Performance & Balancing</div>', 
               unsafe_allow_html=True)
    
    # Level progression
    level_df = load_batch_analytics("level_progression")
    
    if level_df is not None and len(level_df) > 0:
        st.markdown("### Level Difficulty Curve")
        
        fig_difficulty = go.Figure()
        
        fig_difficulty.add_trace(go.Scatter(
            x=level_df['level_id'],
            y=level_df['completion_rate'],
            mode='lines+markers',
            name='Completion Rate',
            line=dict(color='#1f77b4', width=3),
            marker=dict(size=10)
        ))
        
        fig_difficulty.update_layout(
            title='Level Completion Rate',
            xaxis_title='Level',
            yaxis_title='Completion Rate (%)',
            height=400,
            hovermode='x unified'
        )
        
        st.plotly_chart(fig_difficulty, use_container_width=True)
        
        # Difficulty jumps
        st.markdown("### Difficulty Analysis")
        
        st.dataframe(
            level_df[[
                'level_id', 'completion_rate', 'difficulty_jump',
                'difficulty_rating', 'avg_duration_seconds'
            ]].round(2),
            use_container_width=True
        )
        
        # Warnings for big difficulty spikes
        big_jumps = level_df[level_df['difficulty_jump'] > 15]
        if len(big_jumps) > 0:
            st.warning(f"⚠️ Large difficulty spike detected at Level {big_jumps.iloc[0]['level_id']}!")
    else:
        st.info("🎯 Run level progression analysis:\n\n`python scripts/batch_analytics.py --progression`")
    
    # Retention cohorts
    retention_df = load_batch_analytics("retention_cohorts")
    
    if retention_df is not None and len(retention_df) > 0:
        st.markdown("### Retention Curve")
        
        # Show most recent cohort
        latest_cohort = retention_df['cohort_date'].max()
        cohort_data = retention_df[retention_df['cohort_date'] == latest_cohort]
        
        fig_retention = px.line(
            cohort_data,
            x='days_since_first_play',
            y='retention_pct',
            color='game_id',
            title=f'Player Retention - Cohort: {latest_cohort}',
            labels={'retention_pct': 'Retention %', 'days_since_first_play': 'Days Since Install'}
        )
        fig_retention.update_layout(height=400)
        st.plotly_chart(fig_retention, use_container_width=True)


# ============================================================================
# PAGE 5: SPARK ARCHITECTURE
# ============================================================================

elif page == "⚙️ Spark Architecture":
    st.markdown('<div class="section-header">Spark Architecture & Monitoring</div>', 
               unsafe_allow_html=True)
    
    st.markdown("""
    ### Pipeline Architecture
    
    This dashboard visualizes data from a multi-layered Spark pipeline:
    """)
    
    st.code("""
    Event Simulator → Kafka (KRaft) → Spark Streaming → Parquet Files
                                            ↓
                                       Real-Time Metrics
                                            ↓
                                       This Dashboard
                                       
    Parquet Files → Spark Batch → Analytics Results → Dashboard
    """, language="text")
    
    st.markdown("### Key Components")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("**Streaming Pipeline:**")
        st.markdown("""
        - **Kafka Topics:** 8 partitions × 6 topics
        - **Spark Executors:** 1 worker, 2 cores
        - **Processing Mode:** Micro-batch (10s trigger)
        - **State Store:** Checkpointed to disk
        - **Watermark:** 10-minute late data tolerance
        """)
    
    with col2:
        st.markdown("**Batch Pipeline:**")
        st.markdown("""
        - **Window Functions:** Retention cohorts
        - **Aggregations:** DAU/MAU calculations
        - **Joins:** Player segmentation
        - **Optimizations:** Adaptive Query Execution
        - **Output:** Partitioned Parquet files
        """)
    
    st.markdown("### Monitoring Links")
    
    col1, col2, col3 = st.columns(3)
    
    with col1:
        st.markdown("**[Spark UI](http://localhost:8080)**")
        st.caption("Monitor job execution and metrics")
    
    with col2:
        st.markdown("**[Kafka Topics]()**")
        st.caption("View topic configuration")
    
    with col3:
        st.markdown("**[Notebooks](/notebooks)**")
        st.caption("Interactive Spark exploration")
    
    st.markdown("### Architecture Concepts")
    
    with st.expander("🔍 Click to learn about Spark's execution model"):
        st.markdown("""
        **Driver vs Executors:**
        - **Driver:** Converts your code to DAG, schedules tasks
        - **Executors:** Run tasks in parallel on partitions
        
        **Partitioning:**
        - 1 partition = 1 task = 1 thread of execution
        - Kafka partitions map 1:1 to initial Spark partitions
        
        **Shuffle Operations:**
        - Expensive network I/O when data must be redistributed
        - Triggered by: groupBy, join, repartition
        - Minimize with broadcast joins and proper partitioning
        
        **State Management:**
        - Windowed aggregations maintain state per window
        - Checkpointing enables exactly-once semantics
        - Watermarking determines when to finalize windows
        """)


# ============================================================================
# FOOTER
# ============================================================================

st.markdown("---")
st.markdown(
    """
    <div style='text-align: center; color: #666;'>
    🎮 Netflix Games Analytics Platform | 
    Built with Spark, Kafka, and Streamlit | 
    <a href='https://github.com'>View Documentation</a>
    </div>
    """,
    unsafe_allow_html=True
)
