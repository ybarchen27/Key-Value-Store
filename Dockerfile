<<<<<<< HEAD
FROM python:3.12-slim

WORKDIR /app

COPY server.py .

EXPOSE 8081

CMD ["python", "server.py"]
=======
FROM python:3.12-slim

WORKDIR /app

COPY server.py .

EXPOSE 8081

CMD ["python", "server.py"]
>>>>>>> bd4ba68 (add server, dockerfile, and tests)
