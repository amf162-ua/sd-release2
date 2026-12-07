# WM_Registry: API REST de alta y baja de estaciones, por HTTPS (puerto 8443).
# Se construye desde la raíz del repositorio:  docker build -f WM_Registry/Dockerfile .
#
# El par de claves del servidor NO va en la imagen: certs/ se monta como volumen
# (ver deploy/cloud/compose.yml). Así la clave privada nunca acaba en un registro de imágenes.
FROM python:3.12-slim
WORKDIR /app
ENV TZ=CET-1CEST,M3.5.0,M10.5.0/3 PYTHONUNBUFFERED=1 \
    DB_PATH=/data/water_management.db
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/ common/
COPY WM_Registry/ WM_Registry/
EXPOSE 8443
VOLUME /data
CMD ["python", "-u", "WM_Registry/registry.py"]
