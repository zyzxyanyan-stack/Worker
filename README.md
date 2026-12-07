# st-tunnel：用 Cloudflare Worker + Durable Object 把本机 ST 暴露出去

本机主动往外连（只需出站 443，可走 HTTPS_PROXY），不需要任何入站端口。

## 1. 部署中转站（只做一次）
    cd worker
    export CLOUDFLARE_API_TOKEN=...        # 或 npx wrangler login
    npx wrangler secret put TOKEN          # 输入一串长随机字符串（如 openssl rand -hex 24）
    npx wrangler deploy                    # 输出 https://st-tunnel.<账号>.workers.dev

## 2. 启动本机端
    cd client && npm i                     # 若 home 目录有权限问题，放到 /tmp 下
    RELAY_URL=wss://st-tunnel.<账号>.workers.dev/_tunnel \
    TOKEN=<同上> LOCAL_PORT=8000 HTTPS_PROXY=<现有代理> node client.js

## 3. 验证
    curl https://st-tunnel.<账号>.workers.dev/_status   # online
    手机浏览器打开 https://st-tunnel.<账号>.workers.dev  -> ST 登录页

## 注意
- ST 必须保留账号密码登录：所有请求在本机看来都来自 127.0.0.1，会绕过 ST 的 IP 白名单。
- 若 ST 开了 hostWhitelist，需要把 workers.dev 域名加进去。
- Cloudflare token 只给 Workers 权限，用完可撤销。
