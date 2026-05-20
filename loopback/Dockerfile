# Check out https://hub.docker.com/_/node to select a new base image
FROM node:22-trixie-slim


RUN apt-get update
RUN apt install -y curl && rm -rf /var/lib/apt/lists/*
# Set to a non-root built-in user `node`
USER node

# Create app directory (with user `node`)
RUN mkdir -p /home/node/app

WORKDIR /home/node/app

# Install app dependencies
# A wildcard is used to ensure both package.json AND package-lock.json are copied
# where available (npm@5+)
COPY --chown=node package*.json ./
ENV NODE_OPTIONS=--max_old_space_size=2048
RUN npm install

# Bundle app source code
COPY --chown=node . .

RUN npm run build
ENV NODE_EXTRA_CA_CERTS=/etc/ssl/certs/custom/ext-ca.crt

# Bind to all network interfaces so that it can be mapped to the host OS
ENV HOST=0.0.0.0 PORT=5002

EXPOSE ${PORT}
CMD [ "node", "." ]
