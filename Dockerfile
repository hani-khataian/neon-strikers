FROM node:24-alpine
WORKDIR /app
RUN npm install --no-audit --no-fund --ignore-scripts ws@8.23.4
COPY index.html server.mjs ./
USER node
ENV PORT=3000
EXPOSE 3000
CMD ["node","server.mjs"]
