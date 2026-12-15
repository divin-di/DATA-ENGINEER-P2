FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY recon recon
COPY sql sql
COPY tests tests
ENTRYPOINT ["python", "-m", "recon.cli"]
