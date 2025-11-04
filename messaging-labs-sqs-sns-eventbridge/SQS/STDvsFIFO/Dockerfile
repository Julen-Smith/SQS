FROM python:3.12-slim
WORKDIR /app
COPY app.py .
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
WORKDIR /code
#CMD ["python", "app.py"]
CMD ["tail", "-f"]