FROM node:20-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json* tsconfig.json ./
RUN npm ci || npm install

FROM node:20-alpine
WORKDIR /app
COPY --from=deps /app/node_modules ./node_modules
COPY package.json tsconfig.json ./
COPY src ./src
RUN npm run build && npm prune --production
EXPOSE 3001
CMD ["node", "dist/index.js"]
