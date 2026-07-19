# Frontend (Phase 4)

React app: live controversy leaderboard + conflict event feed.

Planned:
- Connect to `ws://localhost:8000/ws/live` for real-time conflict events
- Poll `/leaderboard` for the top-N ranking
- Later: per-article drill-down with edit timeline

Suggested scaffold when you get here:
    npm create vite@latest . -- --template react
