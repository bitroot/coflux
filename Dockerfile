FROM node:26-slim
WORKDIR /app/engine

COPY VERSION /app/VERSION
COPY engine/ ./
RUN npm ci --no-audit --no-fund && npm cache clean --force

ARG data_dir=/data
ENV COFLUX_DATA_DIR=${data_dir}
RUN mkdir -p ${data_dir}

EXPOSE 7777
CMD ["node", "--import", "tsx", "node/src/main.ts"]
