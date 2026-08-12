FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY generate_enrollment_data.py .
COPY scripts/ scripts/

RUN chmod +x scripts/entrypoint.sh

CMD ["scripts/entrypoint.sh"]
