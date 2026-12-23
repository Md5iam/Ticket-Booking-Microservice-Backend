const os = require('os');
const crypto = require('crypto');
const { kafkaHeaders, runWithRequestId, HEADER } = require('./requestContext');

const RELAY_ID = `${os.hostname()}:${process.pid}:${crypto.randomBytes(4).toString('hex')}`;
const CLAIM_STALE_SECONDS = 120;
const MAX_BACKOFF_SECONDS = 300;

function createOutbox({ prisma, logger, sendMessage, intervalMs = 1000, batchSize = 100 }) {
     if (!prisma || !logger || !sendMessage) {
          throw new Error('createOutbox requires prisma, logger and sendMessage');
     }

     let relayTimer = null;
     let passInFlight = null;
     let stopped = false;

     async function enqueue(tx, { topic, key, payload }) {
          if (!tx || typeof tx.outboxEvent?.create !== 'function') {
               throw new Error('enqueue() requires a Prisma transaction client');
          }
          if (!topic) throw new Error('enqueue() requires a topic');

          const headers = kafkaHeaders();

          await tx.outboxEvent.create({
               data: {
                    topic,
                    eventKey: key || `${topic}-${Date.now()}`,
                    payload,
                    headers: Object.keys(headers).length > 0 ? headers : undefined,
               },
          });
     }

     async function claimBatch() {
          return prisma.$queryRaw`
               UPDATE outbox_events o
               SET "claimedAt" = NOW(),
                   "claimedBy" = ${RELAY_ID},
                   "attempts"  = o."attempts" + 1
               FROM (
                    SELECT id FROM outbox_events
                    WHERE "publishedAt" IS NULL
                      AND "nextAttemptAt" <= NOW()
                      AND ("claimedAt" IS NULL
                           OR "claimedAt" < NOW() - make_interval(secs => ${CLAIM_STALE_SECONDS}))
                    ORDER BY "createdAt"
                    LIMIT ${batchSize}
                    FOR UPDATE SKIP LOCKED
               ) due
               WHERE o.id = due.id
               RETURNING o.id, o.topic, o."eventKey", o.payload, o.headers, o.attempts
          `;
     }

     async function markPublished(id) {
          await prisma.$executeRaw`
               UPDATE outbox_events
               SET "publishedAt" = NOW(), "claimedAt" = NULL, "lastError" = NULL
               WHERE id = ${id}
          `;
     }

     async function markFailed(id, attempts, error) {
          const backoffSeconds = Math.min(2 ** Math.min(attempts, 10), MAX_BACKOFF_SECONDS);
          await prisma.$executeRaw`
               UPDATE outbox_events
               SET "claimedAt"     = NULL,
                   "lastError"     = ${String(error).slice(0, 500)},
                   "nextAttemptAt" = NOW() + make_interval(secs => ${backoffSeconds})
               WHERE id = ${id}
          `;
     }

     async function relayOnce() {
          const batch = await claimBatch();
          if (batch.length === 0) return { published: 0, failed: 0 };

          let published = 0;
          let failed = 0;

          for (const row of batch) {
               try {
                    const headers = row.headers || {};
                    const publish = () => sendMessage(row.topic, row.eventKey, row.payload, headers);
                    const requestId = headers[HEADER];
                    await (requestId ? runWithRequestId(requestId, publish) : publish());
                    await markPublished(row.id);
                    published++;
               } catch (error) {
                    failed++;
                    await markFailed(row.id, row.attempts, error.message);

                    logger.warn('Outbox publish failed — will retry', {
                         outboxId: row.id,
                         topic: row.topic,
                         attempts: row.attempts,
                         error: error.message,
                    });
                    break;
               }
          }

          if (published > 0) {
               logger.info(`Outbox relay published ${published} event(s)`);
          }

          return { published, failed };
     }

     async function runPass() {
          if (stopped || passInFlight) return passInFlight;

          passInFlight = (async () => {
               try {
                    await relayOnce();
               } catch (error) {
                    logger.error('Outbox relay pass failed', { error: error.message });
               } finally {
                    passInFlight = null;
               }
          })();

          return passInFlight;
     }

     function startRelay() {
          stopped = false;
          relayTimer = setInterval(runPass, intervalMs);
          if (typeof relayTimer.unref === 'function') relayTimer.unref();
          logger.info(`Outbox relay started (interval: ${intervalMs}ms, batch: ${batchSize})`);
     }

     async function stopRelay() {
          stopped = true;
          if (relayTimer) {
               clearInterval(relayTimer);
               relayTimer = null;
          }

          if (passInFlight) {
               try { await passInFlight; } catch { /* logged inside */ }
          }

          try {
               stopped = false;
               const { published } = await relayOnce();
               if (published > 0) logger.info(`Outbox drained ${published} event(s) on shutdown`);
          } catch (error) {
               logger.warn('Outbox final drain failed — events remain queued for another instance', {
                    error: error.message,
               });
          } finally {
               stopped = true;
          }

          logger.info('Outbox relay stopped');
     }

     return { enqueue, startRelay, stopRelay, relayOnce, relayId: RELAY_ID };
}

module.exports = { createOutbox, RELAY_ID };