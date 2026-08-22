import type { Pool } from "pg";

export class HealthController {
  constructor(private readonly pool: Pool) {}

  check = async () => {
    await this.pool.query("SELECT 1");
    return { status: "ok" };
  };
}
