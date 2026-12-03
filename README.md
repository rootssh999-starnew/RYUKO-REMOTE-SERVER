# RYUKO pairing server

This server implements **pairing only** between the RYUKO HOST and RYUKO TARGET Android apps.
It does not receive screen images, remote input, files, or device contents.

## Deploy

Use a Node.js 20+ host that provides HTTPS/WSS termination (for example, a managed Node app host).
Set the start command to `npm start`. The platform should expose its assigned `PORT` and provide a TLS URL.

After deployment:
- Health check: `https://YOUR-DOMAIN/health`
- WebSocket URL for both apps: `wss://YOUR-DOMAIN`

Do not use `ws://` over the public internet. Do not expose secrets in the app.

## Pairing protocol

1. Target opens a WSS connection and sends `{"type":"target_register"}`.
2. Server replies with a temporary six-digit code.
3. Host opens a separate WSS connection and sends `{"type":"host_request","code":"123456"}`.
4. Server forwards a request to the target.
5. Target owner explicitly approves or declines.
6. Server reports the result to the host.

Codes exist only in server memory and become invalid when the target disconnects or server restarts. Requests expire after 60 seconds.

## Limitations

This is a pairing/signalling foundation only. It does not implement screen capture streaming, remote taps, accessibility-service control, or background operation. Keep the target app open during pairing. Before using it beyond testing, add authentication, abuse controls, persistent audit logs that avoid sensitive content, and deployment-level rate limiting.
