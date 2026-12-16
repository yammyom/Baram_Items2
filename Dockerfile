FROM node:22-slim

WORKDIR /app

ENV NODE_ENV=production
ENV TZ=Asia/Seoul

COPY package*.json ./
RUN npm ci --omit=dev

COPY pipeline ./pipeline

CMD ["node", "pipeline/index.js"]
