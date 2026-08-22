import Fastify, { type FastifyInstance } from "fastify";
import type { Pool } from "pg";
import { HealthController } from "./controllers/health.controller.js";
import { OrdersController } from "./controllers/orders.controller.js";
import type { Log } from "./logger.js";

/** Routes only. Takes its dependencies so it can be built without a broker,
 *  a relay, or a listening port. */
export function buildApp({ pool, log }: { pool: Pool; log: Log }): FastifyInstance {
  const app = Fastify({ logger: false });

  const health = new HealthController(pool);
  const orders = new OrdersController(pool, log);

  app.get("/health", health.check);
  app.post("/orders", orders.place);
  app.get<{ Params: { id: string } }>("/orders/:id", orders.getById);

  return app;
}
