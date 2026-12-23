import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [react()],
  // The server's Content-Security-Policy allows our own files only, so nothing is inlined
  // as a data: URL.
  build: { assetsInlineLimit: 0 },
  server: {
    // The styles and fonts are the approved ones in ../design.
    fs: { allow: [".."] },
    proxy: { "/api": "http://127.0.0.1:8080" },
  },
});
