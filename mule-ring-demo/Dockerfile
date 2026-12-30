FROM node:24-alpine AS build
WORKDIR /app
COPY package*.json ./
RUN npm ci --no-audit --no-fund
COPY index.html vite.config.js tsconfig.json ./
COPY src ./src
RUN npm run check && npm run build

FROM node:24-alpine
ENV NODE_ENV=production HOST=0.0.0.0 PORT=4310 DATA_DIR=/app/data
WORKDIR /app
COPY package*.json ./
RUN npm ci --omit=dev --no-audit --no-fund && mkdir data && chown node:node data
COPY --from=build /app/dist ./dist
COPY server ./server
COPY docs ./docs
COPY integrations ./integrations
USER node
EXPOSE 4310
CMD ["node", "server/index.js"]
