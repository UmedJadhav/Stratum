import { defineConfig } from 'vite';
function loopback(value: string, name: string) {
  const url = new URL(value);
  if (url.protocol !== 'http:' || !['127.0.0.1', 'localhost'].includes(url.hostname) || url.username || url.password || url.pathname !== '/' || url.search || url.hash) throw new Error(`${name} must be a loopback http origin`);
  return value;
}
const target = loopback(process.env.STRATUM_API ?? 'http://127.0.0.1:7878', 'STRATUM_API');
const showcase = process.env.STRATUM_SHOWCASE ? loopback(process.env.STRATUM_SHOWCASE, 'STRATUM_SHOWCASE') : undefined;
const proxy = {
  '/v1': { target, changeOrigin: true, timeout: 15000, proxyTimeout: 15000 },
  ...(showcase ? { '/showcase': { target: showcase, changeOrigin: true, timeout: 15000, proxyTimeout: 15000 } } : {}),
};
export default defineConfig({
  define: { 'import.meta.env.VITE_SHOWCASE_ENABLED': JSON.stringify(Boolean(showcase)) },
  server: { host: '127.0.0.1', port: 5173, strictPort: true, proxy },
  preview: { host: '127.0.0.1', port: 5173, strictPort: true, proxy },
});
