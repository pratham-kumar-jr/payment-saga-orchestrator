import { createPublisher } from "@saga/messaging";
import { buildApp } from "./app.js";
import { config } from "./config.js";
import { pool } from "./db.js";
import { log } from "./logger.js";
import { startRelay } from "./relay.js";

const publisher = await createPublisher({
  clientId: "order-service",
  brokers: config.KAFKA_BROKERS.split(","),
});

const relay = startRelay({ pool, publisher, log });
const app = buildApp({ pool, log });

await app.listen({ port: config.PORT, host: "0.0.0.0" });
log.info({ port: config.PORT }, "order service listening");

let stopping = false;
for (const sig of ["SIGTERM", "SIGINT"] as const) {
  process.on(sig, async () => {
    if (stopping) return;
    stopping = true;
    log.info({ sig }, "shutting down");
    await relay.stop();
    await app.close();
    await publisher.disconnect();
    await pool.end();
    process.exit(0);
  });
}
