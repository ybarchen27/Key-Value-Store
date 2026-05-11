FROM python:3.12-slim

WORKDIR /app

COPY python-tests/requirements.txt .
RUN pip install -r requirements.txt

COPY server.py .

EXPOSE 8081

CMD ["python", "server.py"]
