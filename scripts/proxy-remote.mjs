#!/usr/bin/env node
// 本地开发代理：把 console 的 API / S3 / STS 请求转发到远程 rustfs，
// 并跳过远程的 TLS 证书校验（仅本地开发用，生产请修复对端证书）。
//
// 用法：
//   node scripts/proxy-remote.mjs
//   默认监听 http://127.0.0.1:9443，转发到 https://oss.api.dev.hanssemi.com.cn:1443
//   可用环境变量覆盖：PROXY_PORT、PROXY_TARGET
import http from "node:http"
import https from "node:https"

const LOCAL_PORT = Number(process.env.PROXY_PORT || 9443)
const TARGET = process.env.PROXY_TARGET || "https://oss.api.dev.hanssemi.com.cn:1443"
const target = new URL(TARGET)

const CORS_HEADERS = {
  "access-control-allow-origin": "*",
  "access-control-allow-headers": "*",
  "access-control-allow-methods": "GET,POST,PUT,DELETE,OPTIONS,HEAD",
  "access-control-expose-headers": "*",
  "access-control-max-age": "1728000",
}

const server = http.createServer((req, res) => {
  for (const [key, value] of Object.entries(CORS_HEADERS)) {
    res.setHeader(key, value)
  }

  // 处理浏览器的 CORS 预检
  if (req.method === "OPTIONS") {
    res.writeHead(204)
    res.end()
    return
  }

  const headers = { ...req.headers }
  // 保留原始 Host 头，保证 SigV4 签名 host 与对端验签 host 一致
  headers.host = req.headers.host
  delete headers["proxy-connection"]

  const upstream = https.request(
    {
      host: target.hostname,
      port: target.port || 443,
      path: req.url,
      method: req.method,
      headers,
      rejectUnauthorized: false, // 跳过对端证书校验（开发用）
    },
    (upstreamRes) => {
      const upHeaders = { ...upstreamRes.headers }
      // 对端 openresty 与后端 rustfs 都返回了 CORS 头，会导致
      // `Access-Control-Allow-Origin: *, *` 重复值被浏览器拒绝，这里统一规范化。
      for (const key of [
        "access-control-allow-origin",
        "access-control-allow-methods",
        "access-control-allow-headers",
        "access-control-expose-headers",
        "access-control-max-age",
        "access-control-allow-credentials",
      ]) {
        if (upHeaders[key] !== undefined) delete upHeaders[key]
      }
      for (const [key, value] of Object.entries(CORS_HEADERS)) {
        upHeaders[key] = value
      }
      res.writeHead(upstreamRes.statusCode || 502, upHeaders)
      upstreamRes.pipe(res)
    },
  )

  upstream.on("error", (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { "content-type": "text/plain" })
    }
    res.end(`[proxy-remote] upstream error: ${err.message}`)
  })

  req.pipe(upstream)
})

server.listen(LOCAL_PORT, "127.0.0.1", () => {
  console.log(`[proxy-remote] http://127.0.0.1:${LOCAL_PORT} -> ${TARGET} (TLS verify SKIPPED, dev only)`)
})
