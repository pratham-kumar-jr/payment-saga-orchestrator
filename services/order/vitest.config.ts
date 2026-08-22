import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    // Both test files migrate the same database in beforeEach, so running the
    // files in parallel races two CREATE TABLE statements and fails with a
    // duplicate key on pg_type_typname_nsp_index.
    fileParallelism: false,
  },
});
