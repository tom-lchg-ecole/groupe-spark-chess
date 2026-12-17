FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY tv_producer.py .
CMD ["python", "-u", "tv_producer.py"]
