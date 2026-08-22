import { z } from "zod";

export const config = z
  .object({
    PORT: z.coerce.number().default(3001),
    ORDER_DATABASE_URL: z.string().min(1),
    KAFKA_BROKERS: z.string().default("kafka:9092"),
    LOG_LEVEL: z.string().default("info"),
    // Deliberately below the partition count, so extra partitions wait and lag
    // grows rather than the database being overloaded (DESIGN.md §9.3).
    DB_POOL_SIZE: z.coerce.number().default(10),
  })
  .parse(process.env);

export type Config = typeof config;
