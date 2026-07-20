FROM python:3.11-slim

WORKDIR /app

COPY frontend/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY frontend/manage.py .
COPY frontend/wikiwars_frontend ./wikiwars_frontend
COPY frontend/leaderboard ./leaderboard

EXPOSE 8080
CMD ["python", "manage.py", "runserver", "0.0.0.0:8080"]
