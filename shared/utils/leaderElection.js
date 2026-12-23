const os = require('os');
const crypto = require('crypto');

const HOLDER_ID = `${os.hostname()}:${process.pid}:${crypto.randomBytes(4).toString('hex')}`;

function createLeaderElection({ prisma, logger, name, leaseSeconds = 60 }) {
     if (!prisma || !logger || !name) {
          throw new Error('createLeaderElection requires prisma, logger and name');
     }

     let renewTimer = null;

     async function acquire() {
          try {
               const rows = await prisma.$queryRaw`
                    INSERT INTO leader_leases ("name", "holder", "expiresAt", "updatedAt")
                    VALUES (${name}, ${HOLDER_ID}, NOW() + make_interval(secs => ${leaseSeconds}), NOW())
                    ON CONFLICT ("name") DO UPDATE
                         SET "holder"    = EXCLUDED."holder",
                             "expiresAt" = EXCLUDED."expiresAt",
                             "updatedAt" = NOW()
                         WHERE leader_leases."expiresAt" < NOW()
                            OR leader_leases."holder" = EXCLUDED."holder"
                    RETURNING "holder"
               `;
               return rows.length > 0 && rows[0].holder === HOLDER_ID;
          } catch (err) {
               logger.error(`Leader election failed for "${name}"`, { error: err.message });
               return false;
          }
     }

     async function release() {
          try {
               await prisma.$executeRaw`
                    DELETE FROM leader_leases
                    WHERE "name" = ${name} AND "holder" = ${HOLDER_ID}
               `;
          } catch (err) {
               logger.warn(`Failed to release leadership for "${name}"`, { error: err.message });
          }
     }

     async function withLeadership(fn) {
          const isLeader = await acquire();
          if (!isLeader) {
               logger.debug(`Not the leader for "${name}", skipping cycle`);
               return false;
          }

          const renewIntervalMs = Math.max(5_000, Math.floor((leaseSeconds * 1000) / 3));
          renewTimer = setInterval(async () => {
               const stillLeader = await acquire();
               if (!stillLeader) {
                    logger.warn(`Lost leadership for "${name}" mid-cycle — lease was taken over`);
               }
          }, renewIntervalMs);
          if (typeof renewTimer.unref === 'function') renewTimer.unref();

          try {
               await fn();
               return true;
          } finally {
               clearInterval(renewTimer);
               renewTimer = null;
               await release();
          }
     }

     return { acquire, release, withLeadership, holderId: HOLDER_ID };
}

module.exports = { createLeaderElection, HOLDER_ID };