# Optional packaging exercise; native Python is the low-RAM walkthrough default.
FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
COPY requirements-*.txt ./
RUN pip install --no-cache-dir -r requirements-full.txt && useradd --uid 1000 --create-home lab
COPY --chown=lab:lab . .
RUN mkdir -p /app/data && chown lab:lab /app/data
USER lab
EXPOSE 8000
HEALTHCHECK --interval=20s --timeout=3s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2)"
CMD ["python", "run.py", "api", "--host", "0.0.0.0"]
