import { lstatSync } from "node:fs";
import { resolve } from "node:path";
import { defineConfig } from "vite";
import vue from "@vitejs/plugin-vue";

const base = "/admin/assets/";
const files = ["admin.css", "admin.js", "index.html"];

export default defineConfig({
  base,
  publicDir: false,
  plugins: [vue(), {
    name: "admin-static-assets",
    apply: "build",
    configResolved(config) {
      const outDir = resolve(config.root, config.build.outDir);
      const stat = lstatSync(outDir, { throwIfNoEntry: false });
      if (stat && !stat.isDirectory()) {
        throw new Error(`Admin build output must be an ordinary directory: ${outDir}`);
      }
    },
    generateBundle: {
      order: "post",
      handler(_options, bundle) {
        const emitted = Object.keys(bundle).sort();
        if (emitted.join() !== files.join()) {
          this.error(`Expected only ${files.join(", ")}; got ${emitted.join(", ")}`);
        }
        const entry = bundle["admin.js"];
        if (entry.type !== "chunk" || !entry.isEntry || entry.imports.length || entry.dynamicImports.length) {
          this.error("admin.js must be a self-contained entry chunk");
        }
        const html = String(bundle["index.html"].source);
        const urls = Array.from(html.matchAll(/\s(?:href|src)\s*=\s*["']([^"']+)["']/gi), ([, url]) => url).sort();
        if (urls.join() !== [`${base}admin.css`, `${base}admin.js`].join()) {
          this.error(`Expected only the console script and stylesheet URLs under ${base}`);
        }
      },
    },
  }],
  resolve: {
    alias: [{ find: /^vue$/, replacement: "vue/dist/vue.runtime.esm-bundler.js" }],
  },
  build: {
    emptyOutDir: true,
    cssCodeSplit: false,
    modulePreload: false,
    rollupOptions: {
      output: {
        inlineDynamicImports: true,
        entryFileNames: "admin.js",
        assetFileNames: "admin[extname]",
      },
    },
  },
});
