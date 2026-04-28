import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

export const config = {
  api: { bodyParser: false },
  supportsResponseStreaming: true,
  maxDuration: 60,
};

const BACKEND_URL = (process.env.BACKEND_URL || "").replace(/\/$/, "");

const EXCLUDED_HEADERS = new Set([
  "host",
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "forwarded",
  "x-forwarded-host",
  "x-forwarded-proto",
  "x-forwarded-port",
]);

export default async function handler(req, res) {
  if (!BACKEND_URL) {
    res.statusCode = 500;
    return res.end("Configuration error: BACKEND_URL not set");
  }

  try {
    const requestUrl = BACKEND_URL + req.url;

    const forwardHeaders = {};
    let originIp = null;
    
    for (const key of Object.keys(req.headers)) {
      const headerName = key.toLowerCase();
      const headerValue = req.headers[key];
      
      if (EXCLUDED_HEADERS.has(headerName)) continue;
      if (headerName.startsWith("x-vercel-")) continue;
      if (headerName === "x-real-ip") { originIp = headerValue; continue; }
      if (headerName === "x-forwarded-for") { 
        if (!originIp) originIp = headerValue; 
        continue; 
      }
      
      forwardHeaders[headerName] = Array.isArray(headerValue) 
        ? headerValue.join(", ") 
        : headerValue;
    }
    
    if (originIp) forwardHeaders["x-forwarded-for"] = originIp;

    const requestMethod = req.method;
    const includesBody = requestMethod !== "GET" && requestMethod !== "HEAD";

    const requestOptions = { 
      method: requestMethod, 
      headers: forwardHeaders, 
      redirect: "manual" 
    };
    
    if (includesBody) {
      requestOptions.body = Readable.toWeb(req);
      requestOptions.duplex = "half";
    }

    const backendResponse = await fetch(requestUrl, requestOptions);

    res.statusCode = backendResponse.status;
    
    for (const [headerName, headerValue] of backendResponse.headers) {
      if (headerName.toLowerCase() === "transfer-encoding") continue;
      try { 
        res.setHeader(headerName, headerValue); 
      } catch {}
    }

    if (backendResponse.body) {
      await pipeline(Readable.fromWeb(backendResponse.body), res);
    } else {
      res.end();
    }
  } catch (error) {
    console.error("forwarding error:", error);
    if (!res.headersSent) {
      res.statusCode = 502;
      res.end("Gateway Error");
    }
  }
}
