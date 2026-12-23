function closeHttpServer(server, logger, graceMs = 10_000) {
     return new Promise((resolve) => {
          let settled = false;
          const done = () => {
               if (settled) return;
               settled = true;
               resolve();
          };

          server.close(done);

          // Let in-flight requests finish, but evict idle keep-alive sockets now.
          if (typeof server.closeIdleConnections === 'function') {
               server.closeIdleConnections();
          }

          const forceTimer = setTimeout(() => {
               if (settled) return;
               logger.warn(`HTTP server still had open connections after ${graceMs}ms — forcing close`);
               if (typeof server.closeAllConnections === 'function') {
                    server.closeAllConnections();
               }
               done();
          }, graceMs);

          if (typeof forceTimer.unref === 'function') forceTimer.unref();
     });
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function readinessDrainStep(markShuttingDown, delayMs) {
     return {
          name: 'stop advertising readiness',
          fn: async () => {
               markShuttingDown();
               if (delayMs > 0) await sleep(delayMs);
          },
     };
}

function installGracefulShutdown({ logger, steps, timeoutMs = 30_000 }) {
     let shuttingDown = false;

     const shutdown = async (signal) => {
          if (shuttingDown) {
               logger.warn(`Received ${signal} during shutdown — exiting immediately`);
               process.exit(1);
          }
          shuttingDown = true;

          logger.info(`Received ${signal}, shutting down gracefully...`);

          const forceExit = setTimeout(() => {
               logger.error(`Graceful shutdown exceeded ${timeoutMs}ms — forcing exit`);
               process.exit(1);
          }, timeoutMs);
          if (typeof forceExit.unref === 'function') forceExit.unref();

          for (const { name, fn } of steps) {
               try {
                    await fn();
                    logger.info(`Shutdown step complete: ${name}`);
               } catch (error) {
                    logger.error(`Shutdown step failed: ${name}`, { err: error });
               }
          }

          clearTimeout(forceExit);
          logger.info('Shutdown complete');
          process.exit(0);
     };

     process.on('SIGTERM', () => shutdown('SIGTERM'));
     process.on('SIGINT', () => shutdown('SIGINT'));

     return { shutdown, isShuttingDown: () => shuttingDown };
}

module.exports = { installGracefulShutdown, closeHttpServer, readinessDrainStep, sleep };