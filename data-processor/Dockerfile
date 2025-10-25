# Dockerfile

FROM python:3.10-slim

WORKDIR /app

# Install system dependencies that might be needed by psycopg2
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY ./requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

# Download the NLTK VADER lexicon during the build
RUN python -m nltk.downloader vader_lexicon

COPY . /app/

CMD ["python", "main.py"]