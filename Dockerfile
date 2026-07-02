FROM node:20-alpine
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev
COPY . .
EXPOSE 19989
ENV PORT=19989
CMD ["node", "server.mjs"]
