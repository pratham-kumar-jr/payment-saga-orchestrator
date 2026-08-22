import pg from "pg";
import { config } from "./config.js";

// pg.Pool connects lazily, so importing this opens nothing.
export const pool = new pg.Pool({
  connectionString: config.ORDER_DATABASE_URL,
  max: config.DB_POOL_SIZE,
});
