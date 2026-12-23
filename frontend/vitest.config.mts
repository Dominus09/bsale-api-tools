import { defineConfig } from "vitest/config"

export default defineConfig({
  resolve: { tsconfigPaths: true },
  // test:node ejecuta las pruebas .mjs con el runner nativo de Node.
  test: { include: ["**/*.{test,spec}.{ts,tsx}"] },
})
