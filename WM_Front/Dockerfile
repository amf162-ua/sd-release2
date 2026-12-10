# WM_Front: panel web de WM_Central (Node + Express), puerto 3000.
# Se construye desde la raíz del repositorio:  docker build -f WM_Front/Dockerfile .
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production PUERTO=3000 TZ=CET-1CEST,M3.5.0,M10.5.0/3
COPY WM_Front/package.json WM_Front/package-lock.json ./
RUN npm ci --omit=dev
COPY WM_Front/server.js ./
COPY WM_Front/public/ public/
EXPOSE 3000
USER node
CMD ["node", "server.js"]