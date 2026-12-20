FROM node:24.15.0-alpine
WORKDIR /app
COPY package*.json ./
RUN chown node:node /app
USER node
RUN npm ci
COPY . .
CMD ["npm","run","dev","--","--host","0.0.0.0"]
