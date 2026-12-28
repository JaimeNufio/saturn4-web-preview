FROM node:22-alpine
RUN apk add --no-cache ffmpeg
WORKDIR /app
COPY package.json server.js library.js bambu.js ./
COPY public ./public
RUN mkdir /data && chown node /data
USER node
EXPOSE 8485 8488 8486/udp 8487/udp
HEALTHCHECK --interval=30s --timeout=5s CMD wget -qO- http://127.0.0.1:${PORT:-8485}/healthz || exit 1
CMD ["node", "server.js"]
