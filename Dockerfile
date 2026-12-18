# Imagem do worker e do deploy, com o código dos flows e a configuração dentro.
FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/monitor-bgp
ENV PYTHONPATH=/opt/monitor-bgp

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config/ ./config/
COPY flows/ ./flows/
COPY deploy.py .

# Comando padrão: inicia um worker que fica consultando o pool monitor-bgp.
CMD ["prefect", "worker", "start", "--pool", "monitor-bgp"]
