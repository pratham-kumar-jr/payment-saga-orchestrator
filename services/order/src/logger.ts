import pino from "pino";
import { config } from "./config.js";

export const log = pino({ level: config.LOG_LEVEL, base: { service: "order-service" } });

export type Log = typeof log;
