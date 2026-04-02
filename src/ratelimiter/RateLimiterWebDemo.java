package ratelimiter;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.ArrayList;
import java.util.List;

/**
 * Lightweight web demo for rate limiter algorithms.
 * Uses Java's built-in HttpServer — zero external dependencies.
 *
 * Run:  java ratelimiter.RateLimiterWebDemo
 * Then open http://localhost:8080
 */
public class RateLimiterWebDemo {

    private static final int PORT = 9090;

    // Active limiter instances keyed by session/type
    private static final ConcurrentHashMap<String, RateLimiter> activeLimiters = new ConcurrentHashMap<>();

    public static void main(String[] args) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);

        server.createContext("/", new StaticHandler());
        server.createContext("/api/create", new CreateHandler());
        server.createContext("/api/acquire", new AcquireHandler());
        server.createContext("/api/burst", new BurstHandler());
        server.createContext("/api/reset", new ResetHandler());
        server.createContext("/api/benchmark", new BenchmarkHandler());

        server.setExecutor(Executors.newFixedThreadPool(8));
        server.start();

        System.out.println("===========================================");
        System.out.println("  Rate Limiter Web Demo running!");
        System.out.println("  Open http://localhost:" + PORT + " in your browser");
        System.out.println("===========================================");
    }

    // ─── Helpers ───

    private static void sendJson(HttpExchange ex, int code, String json) throws IOException {
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(code, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.getResponseBody().close();
    }

    private static Map<String, String> parseQuery(String query) {
        Map<String, String> params = new HashMap<>();
        if (query == null) return params;
        for (String pair : query.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2) params.put(kv[0], kv[1]);
        }
        return params;
    }

    // ─── Handlers ───

    /** Serves the single-page HTML frontend. */
    static class StaticHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            InputStream is = RateLimiterWebDemo.class.getResourceAsStream("/ratelimiter/index.html");
            if (is == null) {
                // Fallback: try filesystem relative to working directory
                File f = new File("src/ratelimiter/index.html");
                if (f.exists()) {
                    is = new FileInputStream(f);
                }
            }
            if (is == null) {
                String msg = "index.html not found";
                ex.sendResponseHeaders(404, msg.length());
                ex.getResponseBody().write(msg.getBytes());
                ex.getResponseBody().close();
                return;
            }
            byte[] data = readAll(is);
            ex.getResponseHeaders().set("Content-Type", "text/html; charset=UTF-8");
            ex.sendResponseHeaders(200, data.length);
            ex.getResponseBody().write(data);
            ex.getResponseBody().close();
        }

        private byte[] readAll(InputStream is) throws IOException {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            byte[] tmp = new byte[4096];
            int n;
            while ((n = is.read(tmp)) != -1) buf.write(tmp, 0, n);
            is.close();
            return buf.toByteArray();
        }
    }

    /** POST /api/create?type=...&param1=...&param2=... */
    static class CreateHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            Map<String, String> p = parseQuery(ex.getRequestURI().getQuery());
            String type = p.getOrDefault("type", "");
            int p1, p2;
            try {
                p1 = Integer.parseInt(p.getOrDefault("param1", "10"));
                p2 = Integer.parseInt(p.getOrDefault("param2", "1000"));
            } catch (NumberFormatException e) {
                sendJson(ex, 400, "{\"error\":\"Invalid numeric parameters\"}");
                return;
            }
            if (p1 <= 0 || p2 <= 0) {
                sendJson(ex, 400, "{\"error\":\"Parameters must be positive\"}");
                return;
            }

            RateLimiter rl;
            String desc;
            switch (type) {
                case "fixed_window":
                    rl = new SimpleRateLimiter(p1, p2);
                    desc = p1 + " requests per " + p2 + "ms window";
                    break;
                case "token_bucket":
                    rl = new TokenBucketRateLimiter(p1, p2);
                    desc = "bucket=" + p1 + ", refill=" + p2 + "/sec";
                    break;
                case "leaky_bucket":
                    rl = new LeakyBucketRateLimiter(p1, p2);
                    desc = "capacity=" + p1 + ", leak=" + p2 + "/sec";
                    break;
                case "sliding_window":
                    rl = new SlidingWindowRateLimiter(p1, p2);
                    desc = p1 + " requests per " + p2 + "ms sliding window";
                    break;
                default:
                    sendJson(ex, 400, "{\"error\":\"Unknown type: " + type + "\"}");
                    return;
            }

            activeLimiters.put(type, rl);
            sendJson(ex, 200, "{\"ok\":true,\"name\":\"" + rl.getName() + "\",\"desc\":\"" + desc + "\"}");
        }
    }

    /** POST /api/acquire?type=... */
    static class AcquireHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            Map<String, String> p = parseQuery(ex.getRequestURI().getQuery());
            String type = p.getOrDefault("type", "");
            RateLimiter rl = activeLimiters.get(type);
            if (rl == null) {
                sendJson(ex, 400, "{\"error\":\"Limiter not created. Click Configure first.\"}");
                return;
            }
            boolean allowed = rl.tryAcquire();
            sendJson(ex, 200, "{\"allowed\":" + allowed + "}");
        }
    }

    /** POST /api/burst?type=...&count=... — send N requests rapidly */
    static class BurstHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            Map<String, String> p = parseQuery(ex.getRequestURI().getQuery());
            String type = p.getOrDefault("type", "");
            int count;
            try {
                count = Integer.parseInt(p.getOrDefault("count", "10"));
            } catch (NumberFormatException e) {
                sendJson(ex, 400, "{\"error\":\"Invalid count\"}");
                return;
            }
            if (count <= 0 || count > 1000) {
                sendJson(ex, 400, "{\"error\":\"Count must be 1-1000\"}");
                return;
            }

            RateLimiter rl = activeLimiters.get(type);
            if (rl == null) {
                sendJson(ex, 400, "{\"error\":\"Limiter not created. Click Configure first.\"}");
                return;
            }

            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < count; i++) {
                if (i > 0) sb.append(",");
                sb.append(rl.tryAcquire() ? "true" : "false");
            }
            sb.append("]");
            sendJson(ex, 200, "{\"results\":" + sb.toString() + "}");
        }
    }

    /** POST /api/reset?type=... */
    static class ResetHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            Map<String, String> p = parseQuery(ex.getRequestURI().getQuery());
            String type = p.getOrDefault("type", "");
            RateLimiter rl = activeLimiters.get(type);
            if (rl == null) {
                sendJson(ex, 400, "{\"error\":\"Limiter not created\"}");
                return;
            }
            rl.reset();
            sendJson(ex, 200, "{\"ok\":true}");
        }
    }

    /** POST /api/benchmark?type=...&threads=...&requests=... */
    static class BenchmarkHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            Map<String, String> p = parseQuery(ex.getRequestURI().getQuery());
            String type = p.getOrDefault("type", "");
            int threads, totalReqs;
            try {
                threads = Integer.parseInt(p.getOrDefault("threads", "4"));
                totalReqs = Integer.parseInt(p.getOrDefault("requests", "100000"));
            } catch (NumberFormatException e) {
                sendJson(ex, 400, "{\"error\":\"Invalid parameters\"}");
                return;
            }
            if (threads <= 0 || threads > 64 || totalReqs <= 0 || totalReqs > 2_000_000) {
                sendJson(ex, 400, "{\"error\":\"threads: 1-64, requests: 1-2000000\"}");
                return;
            }

            RateLimiter rl = activeLimiters.get(type);
            if (rl == null) {
                sendJson(ex, 400, "{\"error\":\"Limiter not created. Click Configure first.\"}");
                return;
            }
            rl.reset();

            int perThread = totalReqs / threads;
            AtomicInteger allowed = new AtomicInteger(0);
            AtomicInteger rejected = new AtomicInteger(0);
            CyclicBarrier barrier = new CyclicBarrier(threads);
            ExecutorService pool = Executors.newFixedThreadPool(threads);

            long startNs = System.nanoTime();
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    try { barrier.await(); } catch (Exception ignored) {}
                    for (int r = 0; r < perThread; r++) {
                        if (rl.tryAcquire()) allowed.incrementAndGet();
                        else rejected.incrementAndGet();
                    }
                }));
            }
            for (Future<?> f : futures) {
                try { f.get(30, TimeUnit.SECONDS); } catch (Exception ignored) {}
            }
            pool.shutdown();
            long elapsedNs = System.nanoTime() - startNs;
            double elapsedMs = elapsedNs / 1_000_000.0;
            double throughput = (perThread * threads) / (elapsedMs / 1000.0);

            sendJson(ex, 200, String.format(
                "{\"allowed\":%d,\"rejected\":%d,\"elapsedMs\":%.2f,\"throughput\":%.0f,\"threads\":%d,\"totalRequests\":%d}",
                allowed.get(), rejected.get(), elapsedMs, throughput, threads, perThread * threads));
        }
    }
}
