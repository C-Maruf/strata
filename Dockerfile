# Runs the browser demo (strata/web.py). No dependencies to install:
# Strata uses only the Python standard library.
FROM python:3.12-slim
WORKDIR /app
COPY strata/ strata/
ENV PYTHONUNBUFFERED=1
# Render (and most hosts) pass the port in $PORT; web.py reads it.
CMD ["python", "-m", "strata.web", "--dir", "/tmp/strata-demo"]
