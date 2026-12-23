const { AsyncLocalStorage } = require('node:async_hooks');
const crypto = require('node:crypto');

const storage = new AsyncLocalStorage();
const HEADER = 'x-request-id';

// Accept a client-supplied id only if it is short and safe for logs.
const VALID_ID = /^[A-Za-z0-9._:-]{1,128}$/;

const getRequestId = () => storage.getStore()?.requestId;

/** Express middleware: adopt or create the id, expose it, run the request inside the context. */
function requestContextMiddleware(req, res, next) {
     const incoming = req.headers[HEADER];
     const requestId = typeof incoming === 'string' && VALID_ID.test(incoming) ? incoming : crypto.randomUUID();

     req.requestId = requestId;
     // Write it back onto the request headers so the gateway proxy forwards it downstream.
     req.headers[HEADER] = requestId;
     res.setHeader(HEADER, requestId);

     storage.run({ requestId }, next);
}

/** Run any function (e.g. a Kafka handler) inside a context. Creates an id if none is given. */
const runWithRequestId = (requestId, fn) =>
     storage.run({ requestId: requestId || crypto.randomUUID() }, fn);

/** axios: attach the current id to every outgoing call made with this instance. */
function attachToAxios(axiosInstance) {
     axiosInstance.interceptors.request.use((cfg) => {
          const id = getRequestId();
          if (id) cfg.headers[HEADER] = id;
          return cfg;
     });
     return axiosInstance;
}

/** Kafka: headers carrying the current id (empty object outside a request). */
const kafkaHeaders = (extra = {}) => {
     const id = getRequestId();
     return id ? { ...extra, [HEADER]: id } : extra;
};

/** Kafka: read the id back (headers arrive as Buffers). */
const requestIdFromKafka = (message) => message?.headers?.[HEADER]?.toString();

module.exports = {
     HEADER,
     getRequestId,
     requestContextMiddleware,
     runWithRequestId,
     attachToAxios,
     kafkaHeaders,
     requestIdFromKafka,
};