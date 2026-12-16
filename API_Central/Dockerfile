FROM python:3.12-slim
 
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app
ENV TZ=CET-1CEST,M3.5.0,M10.5.0/3
 
WORKDIR /app
 
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
 
COPY Common/ ./Common/
COPY API_Central/ ./API_Central/
 
EXPOSE 8000
 
CMD ["python", "-u", "API_Central/API_Central.py"]